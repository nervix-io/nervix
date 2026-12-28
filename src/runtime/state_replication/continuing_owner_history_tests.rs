//! Continuing an owner's state replication into a later history over real loopback connections.
//!
//! Layer: test harness.
//! - **Owns.** End-to-end owner and replica tests over real authenticated loopback transports for
//!   Kafka ingestor positions, materialized relay rows and branch-aggregated metric totals when
//!   their owner goes on into a later history (`UnitRun::Continues`), plus guards that a state
//!   starting anew never offers a revision of an earlier one.
//! - **Depends on.** The runtime's state replication, real loopback transports, gossip membership
//!   and temporary `fjall` state stores.
//! - **Must not know.** Consensus elections or external broker protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use fjall::Database;
use futures_util::FutureExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{
    ControlEnvelope, DescribeKafkaOffsets, Envelope, FetchStateCheckpoint, IncomingEnvelopes,
    RemoteOperationFailure, RemoteOperationSubject, ReplicaReadiness, StateCheckpointAvailable,
    StateReplicaReadiness, StateSyncRequest, StateSyncResponse, SyncKafkaOffsets, Transport,
};
use nervix_models::{
    CheckpointLineage, CheckpointRevision, ClusterNodeIncarnation, ClusterNodeName,
    ClusterSchedule, DomainNodeRef, DomainNodeUnitRef, Model, ModelKind, ModelName, NodeSchedule,
    ParseAsType, ResolvedParametrization, ScheduledDomain, SchemaFingerprint, Statement, Timestamp,
    Unit,
};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc, watch,
    },
    task::JoinHandle,
    time::{sleep, timeout},
};
use tempfile::TempDir;

use super::{
    DomainOffsetPosition, Runtime, RuntimeStateKind, RuntimeStatePlacement, StateSyncAck,
    state_snapshot_transfer::{DescribeStateSnapshot, FetchStateSnapshot},
};
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    cluster::ClusterHandle,
    registry::PlannedClusterRevision,
    runtime::{
        UnitCopies,
        test_fixtures::{
            domain, install_unpaced_test_domain, named, scheduled_model, start_loopback_member,
            test_schema,
        },
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for something that has to happen.
const PATIENCE: Duration = Duration::from_secs(15);

/// How long a test waits when asserting that no unwanted offer arrives.
const QUIET_WINDOW: Duration = Duration::from_millis(300);

/// A snapshot interval long enough that no periodic save fires during a test.
const NEVER_PERIODIC: Duration = Duration::from_secs(3_600);

const FIRST_HISTORY: CheckpointLineage = CheckpointLineage::new(10);
const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(11);

/// Two real nodes (`owner` and `replica`) joined by authenticated loopback transports and gossip,
/// each with its own `fjall` state store and full state-replication request/stream handlers.
struct ConnectedPair {
    owner: ClusterNodeName,
    replica: ClusterNodeName,
    owner_runtime: Runtime,
    replica_runtime: Runtime,
    owner_cluster: Arc<ClusterHandle>,
    replica_cluster: Arc<ClusterHandle>,
    owner_transport: Transport,
    replica_transport: Transport,
    drop_acks_before: Arc<AtomicU64>,
    drop_offers_before: Arc<AtomicU64>,
    observed_offers: mpsc::UnboundedReceiver<StateCheckpointAvailable>,
    pumps: Vec<JoinHandle<()>>,
    _owner_dir: TempDir,
    _replica_dir: TempDir,
}

impl ConnectedPair {
    async fn start() -> Self {
        let authority = TestCertificateAuthority::generate();
        let owner = named::<ClusterNodeName>("node-1");
        let replica = named::<ClusterNodeName>("node-2");

        let owner_dir = tempfile::tempdir().assured("temp dir opens");
        let replica_dir = tempfile::tempdir().assured("temp dir opens");
        let owner_db = Database::builder(owner_dir.path())
            .open()
            .assured("owner db opens");
        let replica_db = Database::builder(replica_dir.path())
            .open()
            .assured("replica db opens");

        let owner_runtime = Runtime::with_persistence(Some(owner_db), NEVER_PERIODIC)
            .assured("owner runtime opens");
        let replica_runtime = Runtime::with_persistence(Some(replica_db), NEVER_PERIODIC)
            .assured("replica runtime opens");
        install_unpaced_test_domain(&owner_runtime, &domain("default"));
        install_unpaced_test_domain(&replica_runtime, &domain("default"));

        let (owner_transport, owner_incoming) =
            authority.receiving_interconnect("test", &owner).await;
        let (replica_transport, replica_incoming) =
            authority.receiving_interconnect("test", &replica).await;

        Self::register_owner_handlers(&owner_runtime, &owner_transport);

        let owner_cluster = Arc::new(start_loopback_member(&owner, &owner_transport, None).await);
        let replica_cluster = Arc::new(
            start_loopback_member(
                &replica,
                &replica_transport,
                Some(owner_transport.local_addr()),
            )
            .await,
        );
        owner_runtime.attach_remote_dispatcher(owner_cluster.clone(), owner_transport.clone());
        replica_runtime
            .attach_remote_dispatcher(replica_cluster.clone(), replica_transport.clone());

        let live = BTreeSet::from([owner.clone(), replica.clone()]);
        owner_transport
            .register_outbound_target(replica.clone(), replica_transport.local_addr().into());
        replica_transport
            .register_outbound_target(owner.clone(), owner_transport.local_addr().into());
        owner_transport.replace_live_nodes(&live);
        replica_transport.replace_live_nodes(&live);

        let drop_acks_before = Arc::new(AtomicU64::new(0));
        let drop_offers_before = Arc::new(AtomicU64::new(0));
        let (offer_tx, observed_offers) = mpsc::unbounded_channel();

        let owner_pump = Self::spawn_owner_pump(
            owner_runtime.clone(),
            owner_incoming,
            drop_acks_before.clone(),
        );
        let replica_pump = Self::spawn_replica_pump(
            replica_runtime.clone(),
            replica_incoming,
            drop_offers_before.clone(),
            offer_tx,
        );

        let pair = Self {
            owner,
            replica,
            owner_runtime,
            replica_runtime,
            owner_cluster,
            replica_cluster,
            owner_transport,
            replica_transport,
            drop_acks_before,
            drop_offers_before,
            observed_offers,
            pumps: vec![owner_pump, replica_pump],
            _owner_dir: owner_dir,
            _replica_dir: replica_dir,
        };
        pair.wait_for_gossip().await;
        pair
    }

    fn register_owner_handlers(runtime: &Runtime, transport: &Transport) {
        let rt = runtime.clone();
        transport
            .register_handler::<DescribeKafkaOffsets, _, _>(move |_ctx, req| {
                let rt = rt.clone();
                async move { rt.describe_kafka_offsets(req) }
            })
            .assured("register DescribeKafkaOffsets");

        let rt = runtime.clone();
        transport
            .register_stream_handler::<SyncKafkaOffsets, _, _>(move |_ctx, req| {
                let rt = rt.clone();
                async move { rt.stream_kafka_offsets(req).await }
            })
            .assured("register SyncKafkaOffsets");

        let rt = runtime.clone();
        transport
            .register_handler::<DescribeStateSnapshot, _, _>(move |_ctx, req| {
                let rt = rt.clone();
                async move {
                    let subject = RemoteOperationSubject::state(&req.placement);
                    let placement = RuntimeStatePlacement::from_remote(req.placement)
                        .map_err(|e| RemoteOperationFailure::failed(subject, e.to_string()))?;
                    rt.describe_sealed_materialized_snapshot(&placement, req.after_revision)
                        .await
                }
            })
            .assured("register DescribeStateSnapshot");

        let rt = runtime.clone();
        transport
            .register_stream_handler::<FetchStateSnapshot, _, _>(move |_ctx, req| {
                let rt = rt.clone();
                async move { rt.stream_sealed_materialized_snapshot(req).await }
            })
            .assured("register FetchStateSnapshot");

        let rt = runtime.clone();
        transport
            .register_handler::<StateSyncRequest, _, _>(move |ctx, req| {
                let rt = rt.clone();
                async move {
                    let replica = ctx.peer_node_id();
                    let subject = RemoteOperationSubject::state(&req.placement);
                    let after = req.after;
                    let placement = match RuntimeStatePlacement::from_remote(req.placement) {
                        Ok(p) => p,
                        Err(e) => {
                            return StateSyncResponse {
                                result: Err(RemoteOperationFailure::failed(subject, e.to_string())),
                            };
                        }
                    };
                    let Some(admitted) = rt.resolve_state_replication_request(&placement) else {
                        return StateSyncResponse {
                            result: Err(RemoteOperationFailure::rejected(subject)),
                        };
                    };
                    let result = match rt
                        .answer_state_sync_request(admitted.asked_by(replica), after)
                        .await
                    {
                        Ok(Some(source)) => Ok(Some(source.describe().await)),
                        Ok(None) => Ok(None),
                        Err(err) => Err(err.current_context().as_remote_failure(subject)),
                    };
                    StateSyncResponse { result }
                }
            })
            .assured("register StateSyncRequest");

        let rt = runtime.clone();
        transport
            .register_stream_handler::<FetchStateCheckpoint, _, _>(move |ctx, req| {
                let rt = rt.clone();
                async move {
                    let replica = ctx.peer_node_id();
                    rt.stream_state_checkpoint(replica, req).await
                }
            })
            .assured("register FetchStateCheckpoint");
    }

    fn spawn_owner_pump(
        runtime: Runtime,
        mut incoming: IncomingEnvelopes,
        drop_acks_before: Arc<AtomicU64>,
    ) -> JoinHandle<()> {
        nervix_primitives::task::spawn(async move {
            while let Some(msg) = incoming.recv().await {
                match msg.envelope {
                    Envelope::Control(ControlEnvelope::StateReplicationAck(ack)) => {
                        if ack.lineage.raft_index() < drop_acks_before.load(Ordering::SeqCst) {
                            continue;
                        }
                        if let Ok(placement) = RuntimeStatePlacement::from_remote(ack.placement) {
                            runtime.handle_state_replication_ack(
                                &msg.peer_node_id,
                                StateSyncAck {
                                    placement,
                                    revision: CheckpointRevision::new(ack.lineage, ack.lsm),
                                },
                            );
                        }
                    }
                    Envelope::Control(ControlEnvelope::StateReplicaReadiness(said)) => {
                        runtime.handle_state_replica_readiness(&msg.peer_node_id, said);
                    }
                    _ => {}
                }
            }
        })
    }

    fn spawn_replica_pump(
        runtime: Runtime,
        mut incoming: IncomingEnvelopes,
        drop_offers_before: Arc<AtomicU64>,
        offer_tx: mpsc::UnboundedSender<StateCheckpointAvailable>,
    ) -> JoinHandle<()> {
        nervix_primitives::task::spawn(async move {
            while let Some(msg) = incoming.recv().await {
                if let Envelope::Control(ControlEnvelope::StateCheckpointAvailable(offer)) =
                    msg.envelope
                {
                    let _ = offer_tx.send(offer.clone());
                    if offer.checkpoint.revision().lineage.raft_index()
                        < drop_offers_before.load(Ordering::SeqCst)
                    {
                        continue;
                    }
                    runtime.handle_state_checkpoint_available(&msg.peer_node_id, offer);
                }
            }
        })
    }

    async fn wait_for_gossip(&self) {
        let replica_run = self.replica_cluster.local_incarnation();
        timeout(PATIENCE, async {
            while self.owner_cluster.live_node_incarnation(&self.replica) != Some(replica_run) {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("owner observes replica incarnation via gossip");
    }

    fn replica_incarnation(&self) -> ClusterNodeIncarnation {
        self.replica_cluster.local_incarnation()
    }

    fn owner_hears_readiness(
        &self,
        placement: &RuntimeStatePlacement,
        readiness: ReplicaReadiness,
        counter: u64,
    ) {
        self.owner_runtime.handle_state_replica_readiness(
            &self.replica,
            StateReplicaReadiness {
                placement: placement.to_remote(),
                readiness,
                incarnation: self.replica_incarnation(),
                counter,
            },
        );
    }

    /// Install a schedule on both nodes at `history`, establishing `owner` as primary and `replica`
    /// as replica.
    fn install_schedule(
        &self,
        nodes: Vec<NodeSchedule>,
        unit: &DomainNodeUnitRef,
        history: CheckpointLineage,
    ) -> PlannedClusterRevision {
        let scheduled = ScheduledDomain::new(domain("default"), nodes, Vec::new());
        let plan = PlannedClusterRevision::of(&ClusterSchedule::from_iter([scheduled]))
            .assured("fixture schedule is complete");
        let lineages = BTreeMap::from([(unit.clone(), history)]);
        self.owner_runtime
            .install_checkpoint_lineages(&lineages, &plan, &self.owner);
        self.replica_runtime
            .install_checkpoint_lineages(&lineages, &plan, &self.replica);
        let revision = &plan.domains[&domain("default")].revision;
        self.owner_runtime.install_state_identities(revision);
        self.replica_runtime.install_state_identities(revision);
        plan
    }

    /// Advance the owner into `history` (`UnitRun::Continues`) without changing placement, as when
    /// the owner skipped an intermediate schedule that moved the unit away and back.
    fn owner_continues_into(
        &self,
        plan: &PlannedClusterRevision,
        unit: &DomainNodeUnitRef,
        history: CheckpointLineage,
    ) {
        let lineages = BTreeMap::from([(unit.clone(), history)]);
        self.owner_runtime
            .install_checkpoint_lineages(&lineages, plan, &self.owner);
    }

    async fn drain_offers(&mut self) {
        while self.observed_offers.try_recv().is_ok() {}
    }

    async fn expect_no_offer(&mut self) {
        let arrived = timeout(QUIET_WINDOW, self.observed_offers.recv()).await;
        assert!(
            arrived.is_err(),
            "expected no offer, but replica received: {:?}",
            arrived.ok().flatten()
        );
    }

    async fn shut_down(self) {
        for pump in self.pumps {
            pump.abort();
        }
        self.replica_cluster
            .shutdown()
            .await
            .assured("replica cluster stops");
        self.owner_cluster
            .shutdown()
            .await
            .assured("owner cluster stops");
        self.replica_transport
            .shutdown(test_teardown_ceiling())
            .await;
        self.owner_transport.shutdown(test_teardown_ceiling()).await;
    }
}

fn parse_model(source: &str) -> Model {
    let Statement::Create(statement) =
        nervix_plexus::statement::parse_statement(source).assured("valid fixture statement")
    else {
        panic!("expected CREATE statement");
    };
    (*statement.body)
        .try_map_resource_versions(|_, _| -> Result<u64, std::convert::Infallible> {
            unreachable!("fixture binds no resources")
        })
        .assured("no resource refs")
}

fn kafka_ingestor_schedule(
    owner: &ClusterNodeName,
    replica: &ClusterNodeName,
) -> Vec<NodeSchedule> {
    let placed = vec![owner.clone(), replica.clone()];
    vec![
        scheduled_model(parse_model("CREATE SCHEMA event ( seq I64 )")),
        scheduled_model(parse_model(
            "CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer )",
        )),
        scheduled_model(parse_model(
            "CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event",
        )),
        scheduled_model(parse_model(
            "CREATE RELAY events SCHEMA event UNPARAMETRIZED",
        ))
        .placed_on(Some(owner.clone()), placed.clone()),
        scheduled_model(parse_model(
            "CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' }",
        )),
        scheduled_model(parse_model(
            "CREATE KAFKA TOPIC INGESTOR kept_position FROM broker TOPIC 'events' OFFSET BY \
             DOMAIN INSTANCES 1 MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec TO events \
             INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE",
        ))
        .placed_on(Some(owner.clone()), placed),
    ]
}

fn kafka_unit() -> DomainNodeUnitRef {
    DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain("default"),
            ModelKind::Ingestor,
            named::<ModelName>("kept_position"),
        ),
        Unit::FIRST_INSTANCE,
    )
}

fn materialized_relay_schedule(
    owner: &ClusterNodeName,
    replica: &ClusterNodeName,
    schema: SchemaFingerprint,
) -> Vec<NodeSchedule> {
    let model = parse_model(
        "CREATE RELAY latest_orders SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY \
         TIMESTAMP",
    );
    vec![
        scheduled_model(parse_model("CREATE SCHEMA event ( value I64 )")),
        NodeSchedule::new(model, schema)
            .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
            .placed_on(Some(owner.clone()), vec![owner.clone(), replica.clone()]),
    ]
}

fn relay_unit() -> DomainNodeUnitRef {
    DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain("default"),
            ModelKind::Relay,
            named::<ModelName>("latest_orders"),
        ),
        Unit::SINGLE,
    )
}

/// A Kafka ingestor commits a position and awaits replica quorum while its replica has not yet
/// confirmed in the earlier history. When the owner goes on into a later history, it offers the
/// position again in that history, the replica syncs and confirms it over the real connection, and
/// the waiting commit ends.
#[nervix_primitives::test]
async fn a_waiting_kafka_commit_ends_once_its_continuing_owner_offers_the_position_in_the_later_history()
 {
    let pair = ConnectedPair::start().await;
    let unit = kafka_unit();
    let plan = pair.install_schedule(
        kafka_ingestor_schedule(&pair.owner, &pair.replica),
        &unit,
        FIRST_HISTORY,
    );

    let owner_placement = pair
        .owner_runtime
        .run_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::KafkaOffset,
            ModelKind::Ingestor,
            named::<ModelName>("kept_position"),
            Unit::FIRST_INSTANCE,
            None,
        )
        .assured("owner kafka placement");
    let replica_placement = pair
        .replica_runtime
        .owner_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::KafkaOffset,
            ModelKind::Ingestor,
            named::<ModelName>("kept_position"),
            Unit::FIRST_INSTANCE,
            None,
        )
        .assured("replica kafka placement");

    let owner_state = pair
        .owner_runtime
        .replicated_kafka_offset_state(
            owner_placement.clone(),
            Some(pair.owner.clone()),
            vec![pair.replica.clone()],
            1,
            Some(&pair.owner),
        )
        .assured("owner kafka state")
        .originator
        .assured("owner originates");
    let replica_state = pair
        .replica_runtime
        .replicated_kafka_offset_state(
            replica_placement.clone(),
            Some(pair.owner.clone()),
            vec![pair.replica.clone()],
            1,
            Some(&pair.replica),
        )
        .assured("replica kafka state")
        .installer
        .assured("replica installs");

    let (shutdown_tx, _shutdown_rx) = watch::channel(false);
    let replica_task = pair
        .replica_runtime
        .spawn_kafka_offset_replica_poll_task(
            &shutdown_tx,
            replica_state.clone(),
            UnitCopies::default(),
        )
        .assured("replica poll task starts");

    // Let initial startup sync complete at (FIRST_HISTORY, 0) so the replica is idle waiting for offers.
    timeout(PATIENCE, async {
        while owner_state
            .read()
            .replication()
            .with_progress(|p| p.held(&pair.replica))
            != Some(0)
        {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("initial sync confirms revision 0");

    // Hold back acknowledgements of FIRST_HISTORY so confirmation of revision 1 stays outstanding.
    pair.drop_acks_before
        .store(LATER_HISTORY.raft_index(), Ordering::SeqCst);

    let lsm = owner_state
        .apply_committed_offset(&DomainOffsetPosition {
            topic: "events".to_string(),
            partition: 0,
            offset: 100,
        })
        .assured("commit position 100");
    assert_eq!(lsm, 1);
    pair.owner_runtime.announce_checkpoint(
        owner_state.read().placement(),
        owner_state.read().replication(),
        lsm,
    );

    // Wait until replica has received the FIRST_HISTORY copy (its ack was dropped, so owner still waits).
    timeout(PATIENCE, async {
        while replica_state.read().current_revision() != CheckpointRevision::new(FIRST_HISTORY, 1) {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("replica installed FIRST_HISTORY copy while ack was withheld");

    let mut wait = Box::pin(owner_state.read().wait_for_replica_quorum(lsm));
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "commit is still waiting for replica confirmation"
    );

    // Owner goes on into LATER_HISTORY (`UnitRun::Continues`).
    pair.owner_continues_into(&plan, &unit, LATER_HISTORY);

    // The waiting commit must complete once the owner re-offers in LATER_HISTORY and the replica confirms.
    timeout(PATIENCE, wait)
        .await
        .expect("waiting Kafka offset commit must complete in the later history");
    assert_eq!(
        replica_state.read().current_revision(),
        CheckpointRevision::new(LATER_HISTORY, 1)
    );
    assert_eq!(replica_state.read().next_offset("events", 0), Some(100));

    let _ = shutdown_tx.send(true);
    let _ = replica_task.await;
    pair.shut_down().await;
}

/// A replica refused offers in the earlier history, then says it is ready again after the
/// continuing owner moved into a later history. The owner still knows its newest Kafka position and
/// offers it in the later history.
#[nervix_primitives::test]
async fn a_replica_ready_again_after_a_later_history_is_offered_the_newest_kafka_position() {
    let pair = ConnectedPair::start().await;
    let unit = kafka_unit();
    let plan = pair.install_schedule(
        kafka_ingestor_schedule(&pair.owner, &pair.replica),
        &unit,
        FIRST_HISTORY,
    );

    let owner_placement = pair
        .owner_runtime
        .run_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::KafkaOffset,
            ModelKind::Ingestor,
            named::<ModelName>("kept_position"),
            Unit::FIRST_INSTANCE,
            None,
        )
        .assured("owner kafka placement");
    let replica_placement = pair
        .replica_runtime
        .owner_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::KafkaOffset,
            ModelKind::Ingestor,
            named::<ModelName>("kept_position"),
            Unit::FIRST_INSTANCE,
            None,
        )
        .assured("replica kafka placement");

    let owner_state = pair
        .owner_runtime
        .replicated_kafka_offset_state(
            owner_placement.clone(),
            Some(pair.owner.clone()),
            vec![pair.replica.clone()],
            1,
            Some(&pair.owner),
        )
        .assured("owner kafka state")
        .originator
        .assured("owner originates");
    let replica_state = pair
        .replica_runtime
        .replicated_kafka_offset_state(
            replica_placement.clone(),
            Some(pair.owner.clone()),
            vec![pair.replica.clone()],
            1,
            Some(&pair.replica),
        )
        .assured("replica kafka state")
        .installer
        .assured("replica installs");

    let (shutdown_tx, _shutdown_rx) = watch::channel(false);
    let replica_task = pair
        .replica_runtime
        .spawn_kafka_offset_replica_poll_task(
            &shutdown_tx,
            replica_state.clone(),
            UnitCopies::default(),
        )
        .assured("replica poll task starts");

    timeout(PATIENCE, async {
        while owner_state
            .read()
            .replication()
            .with_progress(|p| p.held(&pair.replica))
            != Some(0)
        {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("initial sync confirms revision 0");

    // Replica refuses offers before the commit and lineage advance.
    pair.owner_hears_readiness(&owner_placement, ReplicaReadiness::NotReady, 1);

    let lsm = owner_state
        .apply_committed_offset(&DomainOffsetPosition {
            topic: "events".to_string(),
            partition: 0,
            offset: 200,
        })
        .assured("commit position 200");
    pair.owner_runtime.announce_checkpoint(
        owner_state.read().placement(),
        owner_state.read().replication(),
        lsm,
    );

    // Owner advances into LATER_HISTORY while replica is still not ready.
    pair.owner_continues_into(&plan, &unit, LATER_HISTORY);
    sleep(Duration::from_millis(100)).await;

    // Now the replica says it is ready again in LATER_HISTORY.
    pair.owner_hears_readiness(&owner_placement, ReplicaReadiness::Ready, 2);

    timeout(PATIENCE, owner_state.read().wait_for_replica_quorum(lsm))
        .await
        .expect("replica ready again after later history must receive and confirm newest position");
    assert_eq!(
        replica_state.read().current_revision(),
        CheckpointRevision::new(LATER_HISTORY, 1)
    );
    assert_eq!(replica_state.read().next_offset("events", 0), Some(200));

    let _ = shutdown_tx.send(true);
    let _ = replica_task.await;
    pair.shut_down().await;
}

/// A continuing owner offers materialized relay rows again in the later history while an earlier
/// confirmation is outstanding, and also offers them to a replica that says "ready again" after
/// the history changed.
#[nervix_primitives::test]
async fn a_continuing_owner_offers_materialized_relay_rows_again_in_the_later_history() {
    let pair = ConnectedPair::start().await;
    let schema = SchemaFingerprint::from_digest([7; 32]);
    let unit = relay_unit();
    let plan = pair.install_schedule(
        materialized_relay_schedule(&pair.owner, &pair.replica, schema),
        &unit,
        FIRST_HISTORY,
    );
    let arrow = test_schema(&[("value", ParseAsType::I64)]).arrow_schema();

    let owner_placement = pair
        .owner_runtime
        .run_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::MaterializedRelay,
            ModelKind::Relay,
            named::<ModelName>("latest_orders"),
            Unit::SINGLE,
            None,
        )
        .assured("owner relay placement");
    let replica_placement = pair
        .replica_runtime
        .owner_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::MaterializedRelay,
            ModelKind::Relay,
            named::<ModelName>("latest_orders"),
            Unit::SINGLE,
            None,
        )
        .assured("replica relay placement");

    let owner_assignment = pair.owner_runtime.replicated_materialized_stream_state(
        owner_placement.clone(),
        arrow.clone(),
        Some(pair.owner.clone()),
        vec![pair.replica.clone()],
        Some(&pair.owner),
    );
    let mut originator = owner_assignment.originator.assured("owner originates");
    let replica_assignment = pair.replica_runtime.replicated_materialized_stream_state(
        replica_placement.clone(),
        arrow,
        Some(pair.owner.clone()),
        vec![pair.replica.clone()],
        Some(&pair.replica),
    );
    let installer = replica_assignment.installer.assured("replica installs");

    let (shutdown_tx, _shutdown_rx) = watch::channel(false);
    let replica_task = pair
        .replica_runtime
        .spawn_materialized_stream_replica_poll_task(
            &shutdown_tx,
            installer.clone(),
            UnitCopies::default(),
        )
        .assured("replica relay poll task starts");

    // Apply and sync one initial row at (FIRST_HISTORY, 1); an empty relay (lsm 0) sends no ack.
    let initial_row = test_runtime_row([("value".to_string(), RuntimeValue::I64(10))])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(1));
    pair.owner_runtime
        .apply_materialized_stream_records(&mut originator, &None, [initial_row])
        .await
        .assured("apply initial relay row");
    pair.owner_runtime.announce_checkpoint(
        originator.read().placement(),
        originator.read().replication(),
        originator.read().current_lsm(),
    );
    timeout(PATIENCE, async {
        while originator
            .read()
            .replication()
            .with_progress(|p| p.held(&pair.replica))
            != Some(1)
        {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("initial relay sync completes");

    // Drop FIRST_HISTORY offers so the offer of revision 2 is outstanding when LATER_HISTORY begins.
    pair.drop_offers_before
        .store(LATER_HISTORY.raft_index(), Ordering::SeqCst);

    let row = test_runtime_row([("value".to_string(), RuntimeValue::I64(42))])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(2));
    pair.owner_runtime
        .apply_materialized_stream_records(&mut originator, &None, [row])
        .await
        .assured("apply relay row");
    pair.owner_runtime.announce_checkpoint(
        originator.read().placement(),
        originator.read().replication(),
        originator.read().current_lsm(),
    );
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        installer.read().current_revision(),
        CheckpointRevision::new(FIRST_HISTORY, 1),
        "replica did not receive the dropped FIRST_HISTORY offer"
    );

    // Owner goes on into LATER_HISTORY; it must re-offer revision 2 so the replica catches up.
    pair.owner_continues_into(&plan, &unit, LATER_HISTORY);

    timeout(PATIENCE, async {
        while originator
            .read()
            .replication()
            .with_progress(|p| p.held(&pair.replica))
            != Some(2)
        {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("replica must receive and confirm relay rows in the later history");
    assert_eq!(
        installer.read().current_revision(),
        CheckpointRevision::new(LATER_HISTORY, 2)
    );
    assert_eq!(
        installer
            .read()
            .record(&None)
            .assured("row installed")
            .row
            .value_at(0)
            .assured("column 0"),
        Some(RuntimeValue::I64(42))
    );

    // Also verify a replica that refused offers and says Ready after a third history gets the newest copy.
    let third = CheckpointLineage::new(12);
    pair.owner_hears_readiness(&owner_placement, ReplicaReadiness::NotReady, 1);
    let row2 = test_runtime_row([("value".to_string(), RuntimeValue::I64(99))])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(3));
    pair.owner_runtime
        .apply_materialized_stream_records(&mut originator, &None, [row2])
        .await
        .assured("apply second relay row");
    pair.owner_runtime.announce_checkpoint(
        originator.read().placement(),
        originator.read().replication(),
        originator.read().current_lsm(),
    );
    pair.owner_continues_into(&plan, &unit, third);
    sleep(Duration::from_millis(100)).await;
    pair.owner_hears_readiness(&owner_placement, ReplicaReadiness::Ready, 2);

    timeout(PATIENCE, async {
        while originator
            .read()
            .replication()
            .with_progress(|p| p.held(&pair.replica))
            != Some(3)
        {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("replica ready again after later history must receive newest relay row");
    assert_eq!(
        installer.read().current_revision(),
        CheckpointRevision::new(third, 3)
    );
    assert_eq!(
        installer
            .read()
            .record(&None)
            .assured("second row installed")
            .row
            .value_at(0)
            .assured("column 0"),
        Some(RuntimeValue::I64(99))
    );

    let _ = shutdown_tx.send(true);
    let _ = replica_task.await;
    pair.shut_down().await;
}

/// A local-only forget save (`request_save`) intentionally stores materialized rows without
/// offering them to replicas. Going on into a later history must not leak that unoffered save.
#[nervix_primitives::test]
async fn a_continuing_owner_withholds_an_unoffered_materialized_forget_save_in_a_later_history() {
    let mut pair = ConnectedPair::start().await;
    let schema = SchemaFingerprint::from_digest([7; 32]);
    let unit = relay_unit();
    let plan = pair.install_schedule(
        materialized_relay_schedule(&pair.owner, &pair.replica, schema),
        &unit,
        FIRST_HISTORY,
    );
    let arrow = test_schema(&[("value", ParseAsType::I64)]).arrow_schema();

    let owner_placement = pair
        .owner_runtime
        .run_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::MaterializedRelay,
            ModelKind::Relay,
            named::<ModelName>("latest_orders"),
            Unit::SINGLE,
            None,
        )
        .assured("owner relay placement");
    let owner_assignment = pair.owner_runtime.replicated_materialized_stream_state(
        owner_placement,
        arrow,
        Some(pair.owner.clone()),
        vec![pair.replica.clone()],
        Some(&pair.owner),
    );
    let mut originator = owner_assignment.originator.assured("owner originates");
    let writer = pair
        .owner_runtime
        .spawn_materialized_stream_snapshot_task(owner_assignment.persistence)
        .assured("writer starts");

    let row = test_runtime_row([("value".to_string(), RuntimeValue::I64(1))])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(1));
    pair.owner_runtime
        .apply_materialized_stream_records(&mut originator, &None, [row])
        .await
        .assured("apply row");
    originator.request_save(originator.read().current_lsm());
    timeout(PATIENCE, async {
        while originator.read().persisted_lsm() != Some(1) {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("requested forget save persists locally");

    pair.drain_offers().await;
    pair.owner_continues_into(&plan, &unit, LATER_HISTORY);
    pair.expect_no_offer().await;

    writer.abort().await;
    pair.shut_down().await;
}

/// A continuing owner offers branch-aggregated metric totals again in the later history while an
/// earlier confirmation is outstanding (even if a described offer of the earlier history is still
/// sitting on the replica), and also offers them to a replica that says "ready again" after the
/// history changed.
#[nervix_primitives::test]
async fn a_continuing_owner_offers_metric_totals_again_in_the_later_history() {
    let pair = ConnectedPair::start().await;
    let schema = SchemaFingerprint::from_digest([7; 32]);
    let unit = relay_unit();
    let plan = pair.install_schedule(
        materialized_relay_schedule(&pair.owner, &pair.replica, schema),
        &unit,
        FIRST_HISTORY,
    );

    let owner_placement = pair
        .owner_runtime
        .run_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::BranchAggregated,
            ModelKind::Relay,
            named::<ModelName>("latest_orders"),
            Unit::SINGLE,
            None,
        )
        .assured("owner metrics placement");
    let replica_placement = pair
        .replica_runtime
        .owner_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::BranchAggregated,
            ModelKind::Relay,
            named::<ModelName>("latest_orders"),
            Unit::SINGLE,
            None,
        )
        .assured("replica metrics placement");

    let owner_totals = pair
        .owner_runtime
        .replicated_branch_aggregated_state(owner_placement.clone(), Some(pair.owner.clone()), true)
        .assured("owner metrics state");
    let replica_totals = pair
        .replica_runtime
        .replicated_branch_aggregated_state(
            replica_placement.clone(),
            Some(pair.owner.clone()),
            false,
        )
        .assured("replica metrics state");

    let (shutdown_tx, _shutdown_rx) = watch::channel(false);
    let replica_task = pair
        .replica_runtime
        .spawn_branch_aggregated_replica_poll_task(
            &shutdown_tx,
            replica_totals.clone(),
            UnitCopies::default(),
        )
        .assured("replica metrics poll task starts");

    // Let initial sync complete at (FIRST_HISTORY, 0) so replica settles waiting for offers.
    timeout(PATIENCE, async {
        while owner_totals
            .replication()
            .with_progress(|p| p.held(&pair.replica))
            != Some(0)
        {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("initial metrics sync confirms revision 0");

    // Drop FIRST_HISTORY acks so confirmation is outstanding when LATER_HISTORY begins.
    pair.drop_acks_before
        .store(LATER_HISTORY.raft_index(), Ordering::SeqCst);

    let lsm = owner_totals.mark_metrics_updated();
    assert_eq!(lsm, 1);
    let snapshot = owner_totals
        .latest_snapshot(&pair.owner_runtime.inner.metrics)
        .assured("capture metrics snapshot");
    pair.owner_runtime
        .inner
        .state_store
        .as_ref()
        .assured("owner has store")
        .persist_captured_snapshot(&owner_placement, &snapshot)
        .assured("persist metrics snapshot");
    owner_totals.persisted(snapshot.revision());
    pair.owner_runtime
        .announce_checkpoint(&owner_placement, owner_totals.replication(), lsm);

    timeout(PATIENCE, async {
        while replica_totals.current_revision() != CheckpointRevision::new(FIRST_HISTORY, 1) {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("replica synced FIRST_HISTORY metrics while ack was dropped");

    // Owner goes on into LATER_HISTORY; it must re-offer revision 1 in LATER_HISTORY.
    pair.owner_continues_into(&plan, &unit, LATER_HISTORY);

    timeout(PATIENCE, async {
        while owner_totals
            .replication()
            .with_progress(|p| p.held(&pair.replica))
            != Some(1)
        {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("replica must receive and confirm metric totals in the later history");
    assert_eq!(
        replica_totals.current_revision(),
        CheckpointRevision::new(LATER_HISTORY, 1)
    );
    assert_eq!(
        owner_totals.current_revision(),
        CheckpointRevision::new(LATER_HISTORY, 1)
    );

    // Also verify a replica that refused offers and says Ready after a third history gets the newest copy.
    let third = CheckpointLineage::new(12);
    pair.owner_hears_readiness(&owner_placement, ReplicaReadiness::NotReady, 1);
    let lsm2 = owner_totals.mark_metrics_updated();
    assert_eq!(lsm2, 2);
    let snapshot2 = owner_totals
        .latest_snapshot(&pair.owner_runtime.inner.metrics)
        .assured("capture second metrics snapshot");
    pair.owner_runtime
        .inner
        .state_store
        .as_ref()
        .assured("owner has store")
        .persist_captured_snapshot(&owner_placement, &snapshot2)
        .assured("persist second metrics snapshot");
    owner_totals.persisted(snapshot2.revision());
    pair.owner_runtime
        .announce_checkpoint(&owner_placement, owner_totals.replication(), lsm2);
    pair.owner_continues_into(&plan, &unit, third);
    sleep(Duration::from_millis(100)).await;
    pair.owner_hears_readiness(&owner_placement, ReplicaReadiness::Ready, 2);

    timeout(PATIENCE, async {
        while owner_totals
            .replication()
            .with_progress(|p| p.held(&pair.replica))
            != Some(2)
        {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("replica ready again after later history must receive newest metric totals");
    assert_eq!(
        replica_totals.current_revision(),
        CheckpointRevision::new(third, 2)
    );

    let _ = shutdown_tx.send(true);
    let _ = replica_task.await;
    pair.shut_down().await;
}

/// A state that starts anew in a later history — after a drop and recreate — never offers a
/// revision of the earlier state, even when a replica says it is ready again.
#[nervix_primitives::test]
async fn a_dropped_and_recreated_state_never_offers_an_earlier_revision_in_a_later_history() {
    let mut pair = ConnectedPair::start().await;
    let schema = SchemaFingerprint::from_digest([7; 32]);
    let unit = relay_unit();
    let _plan1 = pair.install_schedule(
        materialized_relay_schedule(&pair.owner, &pair.replica, schema),
        &unit,
        FIRST_HISTORY,
    );
    let arrow = test_schema(&[("value", ParseAsType::I64)]).arrow_schema();

    let placement1 = pair
        .owner_runtime
        .run_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::MaterializedRelay,
            ModelKind::Relay,
            named::<ModelName>("latest_orders"),
            Unit::SINGLE,
            None,
        )
        .assured("first relay placement");
    let first = pair.owner_runtime.replicated_materialized_stream_state(
        placement1.clone(),
        arrow.clone(),
        Some(pair.owner.clone()),
        vec![pair.replica.clone()],
        Some(&pair.owner),
    );
    let mut originator = first.originator.assured("first originator");
    let row = test_runtime_row([("value".to_string(), RuntimeValue::I64(7))])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(1));
    pair.owner_runtime
        .apply_materialized_stream_records(&mut originator, &None, [row])
        .await
        .assured("apply first row");
    pair.owner_runtime.announce_checkpoint(
        originator.read().placement(),
        originator.read().replication(),
        originator.read().current_lsm(),
    );
    let first_offer = timeout(PATIENCE, pair.observed_offers.recv())
        .await
        .expect("first offer arrives")
        .expect("channel open");
    assert_eq!(
        first_offer.checkpoint.revision(),
        CheckpointRevision::new(FIRST_HISTORY, 1)
    );

    // Drop the relay: withdraw its identity, retire its route and end its held state.
    drop(originator);
    drop(first.persistence);
    let empty_plan =
        PlannedClusterRevision::of(&ClusterSchedule::from_iter([ScheduledDomain::new(
            domain("default"),
            Vec::new(),
            Vec::new(),
        )]))
        .assured("empty schedule");
    pair.owner_runtime
        .install_checkpoint_lineages(&BTreeMap::new(), &empty_plan, &pair.owner);
    pair.owner_runtime
        .install_state_identities(&empty_plan.domains[&domain("default")].revision);
    pair.owner_runtime
        .purge_stale_runtime_state(&domain("default"))
        .assured("purge dropped state");
    pair.drain_offers().await;

    // Recreate the relay in LATER_HISTORY: it starts anew with no earlier revision.
    let _plan2 = pair.install_schedule(
        materialized_relay_schedule(&pair.owner, &pair.replica, schema),
        &unit,
        LATER_HISTORY,
    );
    let placement2 = pair
        .owner_runtime
        .run_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::MaterializedRelay,
            ModelKind::Relay,
            named::<ModelName>("latest_orders"),
            Unit::SINGLE,
            None,
        )
        .assured("recreated relay placement");
    let _recreated = pair.owner_runtime.replicated_materialized_stream_state(
        placement2.clone(),
        arrow,
        Some(pair.owner.clone()),
        vec![pair.replica.clone()],
        Some(&pair.owner),
    );
    pair.owner_hears_readiness(&placement2, ReplicaReadiness::NotReady, 1);
    pair.owner_hears_readiness(&placement2, ReplicaReadiness::Ready, 2);
    pair.expect_no_offer().await;

    pair.shut_down().await;
}

/// A node skips the schedule that dropped a materialized relay and applies the schedule that
/// recreated it with a new schema in a later history. The earlier state's revision is never
/// offered in the later history.
#[nervix_primitives::test]
async fn a_skipped_drop_and_recreate_with_a_new_schema_never_offers_the_earlier_states_revision() {
    let mut pair = ConnectedPair::start().await;
    let first_schema = SchemaFingerprint::from_digest([7; 32]);
    let second_schema = SchemaFingerprint::from_digest([9; 32]);
    let unit = relay_unit();
    let _plan1 = pair.install_schedule(
        materialized_relay_schedule(&pair.owner, &pair.replica, first_schema),
        &unit,
        FIRST_HISTORY,
    );
    let arrow = test_schema(&[("value", ParseAsType::I64)]).arrow_schema();

    let placement1 = pair
        .owner_runtime
        .run_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::MaterializedRelay,
            ModelKind::Relay,
            named::<ModelName>("latest_orders"),
            Unit::SINGLE,
            None,
        )
        .assured("first relay placement");
    let first = pair.owner_runtime.replicated_materialized_stream_state(
        placement1,
        arrow,
        Some(pair.owner.clone()),
        vec![pair.replica.clone()],
        Some(&pair.owner),
    );
    let mut originator = first.originator.assured("first originator");
    let row = test_runtime_row([("value".to_string(), RuntimeValue::I64(7))])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(1));
    pair.owner_runtime
        .apply_materialized_stream_records(&mut originator, &None, [row])
        .await
        .assured("apply first row");
    pair.owner_runtime.announce_checkpoint(
        originator.read().placement(),
        originator.read().replication(),
        originator.read().current_lsm(),
    );
    let first_offer = timeout(PATIENCE, pair.observed_offers.recv())
        .await
        .expect("first offer arrives")
        .expect("channel open");
    assert_eq!(
        first_offer.checkpoint.revision(),
        CheckpointRevision::new(FIRST_HISTORY, 1)
    );
    pair.drain_offers().await;

    // Owner skips the DROP schedule and receives the recreated relay with `second_schema` in LATER_HISTORY.
    let plan2 = PlannedClusterRevision::of(&ClusterSchedule::from_iter([ScheduledDomain::new(
        domain("default"),
        materialized_relay_schedule(&pair.owner, &pair.replica, second_schema),
        Vec::new(),
    )]))
    .assured("recreated schedule");
    pair.owner_continues_into(&plan2, &unit, LATER_HISTORY);

    pair.expect_no_offer().await;
    pair.shut_down().await;
}

/// A revision-only offer of a later owner history discards a buffered described offer of an
/// earlier history on a metric-totals replica, while leaving a newer described offer intact.
#[nervix_primitives::test]
async fn a_later_revision_offer_discards_a_buffered_earlier_described_metric_offer() {
    let pair = ConnectedPair::start().await;
    let schema = SchemaFingerprint::from_digest([7; 32]);
    let unit = relay_unit();
    let _plan = pair.install_schedule(
        materialized_relay_schedule(&pair.owner, &pair.replica, schema),
        &unit,
        FIRST_HISTORY,
    );
    let replica_placement = pair
        .replica_runtime
        .owner_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::BranchAggregated,
            ModelKind::Relay,
            named::<ModelName>("latest_orders"),
            Unit::SINGLE,
            None,
        )
        .assured("replica metrics placement");
    let replica_totals = pair
        .replica_runtime
        .replicated_branch_aggregated_state(
            replica_placement.clone(),
            Some(pair.owner.clone()),
            false,
        )
        .assured("replica metrics state");

    let described = nervix_interconnect::StateSnapshotEnvelope {
        lineage: FIRST_HISTORY,
        lsm: 1,
        length: 16,
        digest: [1; 32],
    };
    pair.replica_runtime.handle_state_checkpoint_available(
        &pair.owner,
        StateCheckpointAvailable {
            placement: replica_placement.to_remote(),
            checkpoint: nervix_interconnect::OfferedCheckpoint::Described(described.clone()),
        },
    );
    pair.replica_runtime.handle_state_checkpoint_available(
        &pair.owner,
        StateCheckpointAvailable {
            placement: replica_placement.to_remote(),
            checkpoint: nervix_interconnect::OfferedCheckpoint::Revision(CheckpointRevision::new(
                LATER_HISTORY,
                1,
            )),
        },
    );
    assert!(
        replica_totals.take_offered_checkpoint().is_none(),
        "a newer revision-only offer must discard an earlier described offer"
    );

    let later_described = nervix_interconnect::StateSnapshotEnvelope {
        lineage: LATER_HISTORY,
        lsm: 2,
        length: 16,
        digest: [2; 32],
    };
    pair.replica_runtime.handle_state_checkpoint_available(
        &pair.owner,
        StateCheckpointAvailable {
            placement: replica_placement.to_remote(),
            checkpoint: nervix_interconnect::OfferedCheckpoint::Described(later_described.clone()),
        },
    );
    pair.replica_runtime.handle_state_checkpoint_available(
        &pair.owner,
        StateCheckpointAvailable {
            placement: replica_placement.to_remote(),
            checkpoint: nervix_interconnect::OfferedCheckpoint::Revision(CheckpointRevision::new(
                FIRST_HISTORY,
                5,
            )),
        },
    );
    assert_eq!(
        replica_totals.take_offered_checkpoint(),
        Some(later_described),
        "an older revision-only offer must leave a newer described offer intact"
    );

    pair.shut_down().await;
}
