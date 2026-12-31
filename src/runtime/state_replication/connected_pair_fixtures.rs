//! The owner and the replica of a unit's state, as two real nodes with a store each.
//!
//! Layer: test harness.
//! - **Owns.** Both nodes' runtimes, state stores, authenticated loopback transports and gossip
//!   membership, the production handlers that answer a replica, which offers and acknowledgements a
//!   test holds back or reads, which write of the replica's store fails, and the schedule of one
//!   materialized relay on both nodes.
//! - **Depends on.** The runtime's state replication, real loopback transports, gossip membership
//!   and temporary `fjall` state stores.
//! - **Must not know.** Consensus elections, or what a test expects a replica to have.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    time::Duration,
};

use fjall::Database;
use futures_util::FutureExt as _;
use meticulous::ResultExt as _;
use nervix_checkpoint_replication::CheckpointReplication;
use nervix_interconnect::{
    ControlEnvelope, DescribeKafkaOffsets, Envelope, FetchStateCheckpoint, IncomingEnvelopes,
    RemoteOperationFailure, RemoteOperationSubject, ReplicaReadiness, StateCheckpointAvailable,
    StateReplicaReadiness, StateSyncRequest, StateSyncResponse, SyncKafkaOffsets, Transport,
};
use nervix_models::{
    CheckpointLineage, CheckpointRevision, ClusterNodeIncarnation, ClusterNodeName,
    ClusterSchedule, DomainNodeRef, DomainNodeUnitRef, LocalDatabase, Model, ModelKind, ModelName,
    NodeSchedule, ResolvedParametrization, ScheduledDomain, SchemaFingerprint, Statement, Unit,
};
use nervix_primitives::{
    sync::{
        Arc, StdArc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    task::JoinHandle,
    time::{sleep, timeout},
};
use nervix_recovery::NoReceiver as _;
use tempfile::TempDir;

use super::{
    Runtime, RuntimeStatePlacement, StateSyncAck,
    state_snapshot_transfer::{DescribeStateSnapshot, FetchStateSnapshot},
};
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    cluster::ClusterHandle,
    local_database::testing::RecordedFailures,
    registry::PlannedClusterRevision,
    runtime::{
        RuntimeEnvironment, RuntimeSettings,
        test_fixtures::{
            domain, install_unpaced_test_domain, named, scheduled_model, start_loopback_member,
        },
    },
};

/// How long a test waits for something that has to happen.
pub(super) const PATIENCE: Duration = Duration::from_secs(15);

/// How long a test waits when asserting that no unwanted offer arrives.
const QUIET_WINDOW: Duration = Duration::from_millis(300);

/// A snapshot interval long enough that no periodic save fires during a test.
pub(super) const NEVER_PERIODIC: Duration = Duration::from_secs(3_600);

/// Two real nodes (`owner` and `replica`) joined by authenticated loopback transports and gossip,
/// each with its own `fjall` state store and full state-replication request/stream handlers.
pub(super) struct ConnectedPair {
    pub(super) owner: ClusterNodeName,
    pub(super) replica: ClusterNodeName,
    pub(super) owner_runtime: Runtime,
    pub(super) replica_runtime: Runtime,
    owner_cluster: Arc<ClusterHandle>,
    replica_cluster: Arc<ClusterHandle>,
    owner_transport: Transport,
    replica_transport: Transport,
    pub(super) drop_acks_before: Arc<AtomicU64>,
    pub(super) drop_offers_before: Arc<AtomicU64>,
    /// Every offer that reached the replica's node, the ones a test keeps from the replica
    /// included. The replica knows of any other one before a test reads it here.
    pub(super) observed_offers: mpsc::UnboundedReceiver<StateCheckpointAvailable>,
    /// Every revision the replica confirmed, the ones a test keeps from the owner included.
    pub(super) observed_acks: mpsc::UnboundedReceiver<CheckpointRevision>,
    /// Fails an operation of the replica's store when a test asks for it.
    pub(super) replica_failures: StdArc<RecordedFailures>,
    pumps: Vec<JoinHandle<()>>,
    _owner_dir: TempDir,
    replica_dir: TempDir,
}

impl ConnectedPair {
    pub(super) async fn start() -> Self {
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
        let replica_failures = RecordedFailures::new();
        let replica_environment = RuntimeEnvironment {
            db: Some(replica_db),
            database_failures: replica_failures.handle(LocalDatabase::Node),
            ..RuntimeEnvironment::transient(nervix_execution::Executor::default())
        };
        let replica_settings = RuntimeSettings::resolve(Some(NEVER_PERIODIC), None)
            .assured("an hour is a valid snapshot interval");
        let replica_runtime = Runtime::with_environment(replica_environment, replica_settings)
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
        let (ack_tx, observed_acks) = mpsc::unbounded_channel();

        let owner_pump = Self::spawn_owner_pump(
            owner_runtime.clone(),
            owner_incoming,
            drop_acks_before.clone(),
            ack_tx,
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
            observed_acks,
            replica_failures,
            pumps: vec![owner_pump, replica_pump],
            _owner_dir: owner_dir,
            replica_dir,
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
        ack_tx: mpsc::UnboundedSender<CheckpointRevision>,
    ) -> JoinHandle<()> {
        nervix_primitives::task::spawn(async move {
            while let Some(msg) = incoming.recv().await {
                match msg.envelope {
                    Envelope::Control(ControlEnvelope::StateReplicationAck(ack)) => {
                        ack_tx
                            .send(CheckpointRevision::new(ack.lineage, ack.lsm))
                            .means_shutdown("the test that reads what the replica confirmed");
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
                    let dropped = offer.checkpoint.revision().lineage.raft_index()
                        < drop_offers_before.load(Ordering::SeqCst);
                    if !dropped {
                        runtime.handle_state_checkpoint_available(&msg.peer_node_id, offer.clone());
                    }
                    offer_tx
                        .send(offer)
                        .means_shutdown("the test that reads what the owner offered");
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

    /// Where the replica keeps its state store.
    pub(super) fn replica_directory(&self) -> &Path {
        self.replica_dir.path()
    }

    pub(super) fn owner_hears_readiness(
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
    pub(super) fn install_schedule(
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
    pub(super) fn owner_continues_into(
        &self,
        plan: &PlannedClusterRevision,
        unit: &DomainNodeUnitRef,
        history: CheckpointLineage,
    ) {
        let lineages = BTreeMap::from([(unit.clone(), history)]);
        self.owner_runtime
            .install_checkpoint_lineages(&lineages, plan, &self.owner);
    }

    pub(super) async fn drain_offers(&mut self) {
        while self.observed_offers.try_recv().is_ok() {}
    }

    pub(super) async fn expect_no_offer(&mut self) {
        let arrived = timeout(QUIET_WINDOW, self.observed_offers.recv()).await;
        assert!(
            arrived.is_err(),
            "expected no offer, but replica received: {:?}",
            arrived.ok().flatten()
        );
    }

    pub(super) async fn shut_down(self) {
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

/// Takes away whatever would wake a replica's task again right after the round it starts with: the
/// publication of its copy, and each offer that came before the task. That first round asks for all
/// that the owner has, so it covers them. Another one could take a row that a test gives the owner
/// only later.
pub(super) fn forget_earlier_wakeups(replication: &CheckpointReplication) {
    replication.next_announcement().now_or_never();
}

pub(super) fn parse_model(source: &str) -> Model {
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

pub(super) fn materialized_relay_schedule(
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

pub(super) fn relay_unit() -> DomainNodeUnitRef {
    DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain("default"),
            ModelKind::Relay,
            named::<ModelName>("latest_orders"),
        ),
        Unit::SINGLE,
    )
}
