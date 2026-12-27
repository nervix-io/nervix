//! A server with a state store that runs, or copies, a graph whose units hold a state of every kind
//! that differs in who saves it.
//!
//! Layer: test harness.
//!
//! - **Owns.** The graph, the server it is installed on, the work it does there, and what the
//!   server holds and stores of it.
//! - **Depends on.** The runtime's domain rebuild, a loopback cluster and a state store in a
//!   temporary directory.
//! - **Must not know.** What a sync concludes from any of it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use fjall::Database;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::DomainOffsetPosition;
use nervix_execution::Executor;
use nervix_interconnect::Transport;
use nervix_models::{
    CheckpointLineage, CheckpointRevision, ClusterNodeName, ClusterSchedule,
    DataPlaneSettingOverrides, DataPlaneSettings, DomainName, DomainNodeUnitRef, DomainState,
    Model, ModelKind, ModelName, NodeRef, NodeUnitRef, ParseAsType, RelayName, ScheduledDomain,
    Statement, StopEnding, StopRequestId,
};
use nervix_primitives::{
    sync::StdArc,
    time::{sleep, timeout},
};
use tempfile::TempDir;

use crate::{
    application::test_fixtures::TestCertificateAuthority,
    registry::PlannedClusterRevision,
    runtime::{
        AckOutcome, AckSet, OwnerEntry, RelayRecordBatch, ReplicatedKafkaOffsetState,
        ReplicatedMaterializedRelayState, Runtime, RuntimeEnvironment, RuntimeSettings,
        RuntimeStateKind, RuntimeStatePlacement, RuntimeStateStore, named, scheduled_model,
        scheduled_node::ScheduledNodeTask,
        state_replication::routing::ReplicatedState,
        test_fixtures::{FreezingMove, attach_loopback_cluster_over, end_test_domain_stop},
        test_schema, unpaced_domain_state,
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for something that has to happen.
pub(super) const WAIT: Duration = Duration::from_secs(30);

/// Longer than any test waits.
const HOUR: Duration = Duration::from_secs(3_600);

/// The cluster of every server a test starts.
pub(super) const CLUSTER: &str = "test";

/// The server that owns every unit of the graph.
pub(super) const OWNER: &str = "node-1";
/// A server that copies them.
pub(super) const REPLICA: &str = "node-2";

/// The Kafka topic `source` reads.
pub(super) const TOPIC: &str = "payloads";

/// The graph. Its Kafka reader is suspended, so nothing looks for a broker.
///
/// | Unit | What it holds |
/// |---|---|
/// | relay `latest` | the newest row |
/// | deduplicator `ledger` | what it has seen in each branch, and the list of its branches |
/// | reorderer `waiting` | the rows it holds back in each branch, and the list of its branches |
/// | reingestor `repartition` | the list each of its routes keeps |
/// | ingestor `source` | how far the domain read the topic, and the list its readers left |
/// | ingestor `intake` | the list its running route keeps |
///
/// All but the relay count what they do. The reorderer holds its rows for longer than any test
/// runs, so it takes them apart from the answers to them.
const GRAPH: [&str; 14] = [
    "CREATE SCHEMA payload (tenant STRING)",
    "CREATE WIRE JSON SCHEMA payload_wire MODE STRICT (tenant string)",
    "CREATE WIRE JSON CODEC payload_codec FROM WIRE SCHEMA payload_wire TO SCHEMA payload",
    "CREATE RELAY incoming SCHEMA payload UNPARAMETRIZED",
    "CREATE RELAY once SCHEMA payload UNPARAMETRIZED",
    "CREATE RELAY ordered SCHEMA payload UNPARAMETRIZED",
    "CREATE RELAY outgoing SCHEMA payload UNPARAMETRIZED",
    "CREATE RELAY latest SCHEMA payload UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP",
    "CREATE DEDUPLICATOR ledger FROM incoming DEDUPLICATE ON SCHEMA payload INHERIT ALL MAX TIME \
     24h UNPARAMETRIZED TO once INHERIT ALL FLUSH IMMEDIATE",
    "CREATE REORDERER waiting FROM once DETACHED BY SCHEMA payload INHERIT ALL MAX TIME 24h \
     UNPARAMETRIZED TO ordered INHERIT ALL FLUSH EACH 24h MAX BATCH SIZE 1MiB",
    "CREATE REINGESTOR repartition FROM once TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH \
     IMMEDIATE",
    "CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' }",
    "CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'payloads' OFFSET BY DOMAIN INSTANCES 1 \
     MODE NO ACK ON QUIESCE SUSPEND DECODE USING payload_codec TO incoming INHERIT ALL \
     UNPARAMETRIZED FLUSH IMMEDIATE",
    "CREATE CLIENT PRODUCER INGESTOR intake FROM SCHEMA payload MODE ACK PARALLEL MAX 4 ACK \
     TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW TO incoming \
     INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE",
];

/// The one unit of the graph node `name`, as the node's declaration makes it: the reader of the
/// topic declares one instance, and every other node runs as a single unit.
pub(super) fn unit(kind: ModelKind, name: &str) -> NodeUnitRef {
    let node = NodeRef::new(kind, named::<ModelName>(name));
    let declared = graph(&crate::runtime::domain("default"), &[]);
    for (unit, _) in declared.placement.units() {
        if unit.node == node {
            return unit;
        }
    }
    panic!("the graph has no {node:?}");
}

/// The Models `statements` create, none of which names a resource.
pub(super) fn models(statements: &[&str]) -> Vec<Model> {
    let mut models = Vec::with_capacity(statements.len());
    for source in statements {
        let Statement::Create(statement) = nervix_plexus::statement::parse_statement(source)
            .assured("the fixture uses complete current statements")
        else {
            panic!("the fixture only creates Models");
        };
        let model = (*statement.body)
            .try_map_resource_versions(|_, _| -> Result<u64, std::convert::Infallible> {
                unreachable!("these statements name no resource")
            })
            .assured("Models without a resource need no resolution");
        models.push(model);
    }
    models
}

/// The graph of `models` in `domain`, with every unit owned by `owner` and copied by `replicas`.
pub(super) fn placed(
    domain: &DomainName,
    models: Vec<Model>,
    owner: &str,
    replicas: &[&str],
) -> ScheduledDomain {
    let owner = named::<ClusterNodeName>(owner);
    let mut assigned = vec![owner.clone()];
    for replica in replicas {
        assigned.push(named(replica));
    }
    let mut nodes = Vec::with_capacity(models.len());
    for model in models {
        nodes.push(scheduled_model(model).placed_on(Some(owner.clone()), assigned.clone()));
    }
    ScheduledDomain::new(domain.clone(), nodes, Vec::new())
}

/// The graph with every unit owned by [`OWNER`] and copied by `replicas`.
fn graph(domain: &DomainName, replicas: &[&str]) -> ScheduledDomain {
    let mut graph = placed(domain, models(&GRAPH), OWNER, replicas);
    graph
        .schedule
        .partition_topology
        .suspended
        .insert(named("source"));
    graph
}

/// Whether [`SyncedServer::work`] changes the state `kind` of `unit`. No producer sends anything to
/// `intake`, and `source` reads nothing, so of these two only the offsets of `source` move.
pub(super) fn changed_by_work(unit: &NodeUnitRef, kind: RuntimeStateKind) -> bool {
    match unit.node.identifier.as_str() {
        "intake" => false,
        "source" => kind == RuntimeStateKind::KafkaOffset,
        _ => true,
    }
}

/// Wait until `condition` holds of something that nothing announces to a test.
pub(super) async fn until(condition: impl Fn() -> bool) {
    let held = async {
        while !condition() {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(WAIT, held)
        .await
        .assured("what the test waits for happens in time");
}

/// A unit of the graph and the states with a saved form it keeps.
pub(super) struct StateKeeper {
    pub(super) unit: NodeUnitRef,
    pub(super) kinds: Vec<RuntimeStateKind>,
}

/// A server with a state store whose regular saves are an hour apart.
pub(super) struct SyncedServer {
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) directory: TempDir,
    /// The name under which the cluster knows the server.
    pub(super) local: ClusterNodeName,
    /// The server's connections to the others of its cluster.
    pub(super) transport: Transport,
    /// Certifies the servers of the cluster.
    pub(super) authority: TestCertificateAuthority,
}

impl SyncedServer {
    /// The server `name`, which knows the domain and runs nothing of it yet.
    pub(super) async fn start(name: &str) -> Self {
        let directory = tempfile::tempdir().assured("the test can create a state directory");
        Self::start_over(name, directory).await
    }

    /// The server `name`, whose branches publish what they change once an hour at most.
    pub(super) async fn start_with_hourly_offers(name: &str) -> Self {
        let directory = tempfile::tempdir().assured("the test can create a state directory");
        let hourly = DataPlaneSettingOverrides {
            state_publication_interval: Some(HOUR),
            ..DataPlaneSettingOverrides::default()
        };
        Self::start_with(name, directory, hourly).await
    }

    /// The server `name` over the state store in `directory`.
    pub(super) async fn start_over(name: &str, directory: TempDir) -> Self {
        Self::start_with(name, directory, DataPlaneSettingOverrides::default()).await
    }

    async fn start_with(
        name: &str,
        directory: TempDir,
        data_plane: DataPlaneSettingOverrides,
    ) -> Self {
        let database = Database::builder(directory.path())
            .open()
            .assured("the state directory opens as a database");
        let environment = RuntimeEnvironment {
            db: Some(database),
            ..RuntimeEnvironment::transient(Executor::default())
        };
        let mut settings = RuntimeSettings::resolve(Some(HOUR), None)
            .assured("the runtime settings declare no validation");
        settings.data_plane = DataPlaneSettings::resolve(data_plane)
            .assured("an hour is a valid publication interval");
        let runtime = Runtime::with_environment(environment, settings)
            .assured("the runtime opens its state store");
        let local = named::<ClusterNodeName>(name);
        // Membership lists this server alone, so a round that asks a unit's owner for its state
        // waits for that server to come back, and ends at once when its task is told to stop.
        let authority = TestCertificateAuthority::generate();
        let transport = authority.interconnect(CLUSTER, &local).await;
        transport.replace_live_nodes(&BTreeSet::from([local.clone()]));
        attach_loopback_cluster_over(&runtime, &local, transport.clone()).await;
        let domain = crate::runtime::domain("default");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        Self {
            runtime,
            domain,
            directory,
            local,
            transport,
            authority,
        }
    }

    /// Learn that the committed schedule has this server run `unit` in `history`, which a server
    /// does before it installs a schedule. A unit without a committed history is in whatever one
    /// its assignment names.
    pub(super) fn follow_history(&self, unit: &NodeUnitRef, history: CheckpointLineage) {
        let scheduled = DomainNodeUnitRef::new(unit.node.in_domain(&self.domain), unit.unit);
        let schedule = ClusterSchedule::from_iter([graph(&self.domain, &[])]);
        let plan = PlannedClusterRevision::of(&schedule)
            .assured("the fixture schedules a complete domain");
        self.runtime.install_checkpoint_lineages(
            &BTreeMap::from([(scheduled, history)]),
            &plan,
            &self.local,
        );
    }

    /// Install the graph, whose units `replicas` keep copies of, in place of what runs. No ingestor
    /// starts with it.
    pub(super) async fn install(&self, replicas: &[&str]) {
        self.install_revision(Some(graph(&self.domain, replicas)))
            .await;
    }

    /// Install `graph` in place of what runs. No ingestor starts with it.
    pub(super) async fn install_graph(&self, graph: ScheduledDomain) {
        self.install_revision(Some(graph)).await;
    }

    /// Withdraw the graph.
    pub(super) async fn withdraw(&self) {
        self.install_revision(None).await;
    }

    /// Cut off the task of the processor unit `unit` where it is, as an enforced stop does with one
    /// that is still at work when the stop reaches it.
    pub(super) async fn cut_off(&self, unit: &NodeUnitRef) {
        self.with_processor(unit, |processor| processor.task.abort());
        until(|| self.with_processor(unit, |processor| processor.task.is_finished())).await;
    }

    /// End the domain as an enforced stop does, which waits for no task: one that is still at work
    /// saves nothing more. The domain keeps its schedule, and runs nothing of it.
    pub(super) async fn enforce_stop(&self, replicas: &[&str]) {
        let enforced = StopEnding::Enforced {
            by: StopRequestId::Licensing,
        };
        end_test_domain_stop(&self.runtime, &self.domain, enforced);
        self.install(replicas).await;
    }

    /// Start the stopped domain again.
    pub(super) async fn start_again(&self, replicas: &[&str]) {
        let state = DomainState {
            start_version: 1,
            ..unpaced_domain_state(self.domain.as_str())
        };
        self.runtime
            .sync_domains(&BTreeMap::from([(self.domain.clone(), state)]));
        self.install(replicas).await;
    }

    /// Begin a planned move of `unit`, which freezes the unit once it has no work left.
    pub(super) async fn begin_move(&self, unit: &NodeUnitRef) -> FreezingMove {
        let unit = DomainNodeUnitRef::new(unit.node.in_domain(&self.domain), unit.unit);
        let begun = async {
            loop {
                nervix_primitives::task::consume_budget().await;
                if let Some(begun) = FreezingMove::begin(&self.runtime, &unit) {
                    return begun;
                }
                sleep(Duration::from_millis(5)).await;
            }
        };
        timeout(WAIT, begun)
            .await
            .assured("the unit finishes its work in time")
    }

    /// Have the branches of the processor unit `unit` leave what they hold ready for its next owner,
    /// as `planned` does once it has frozen the unit.
    pub(super) async fn hand_over(&self, unit: &NodeUnitRef, planned: &FreezingMove) {
        let commands = self.with_processor(unit, |processor| processor.commands.clone());
        let handed_over = ScheduledNodeTask::checkpoint_via(&commands, planned.checkpoint());
        timeout(WAIT, handed_over)
            .await
            .assured("the unit answers the move in time")
            .assured("the unit leaves its state ready");
    }

    /// What `read` finds of the task that runs the processor unit `unit`.
    fn with_processor<T>(&self, unit: &NodeUnitRef, read: impl Fn(&ScheduledNodeTask) -> T) -> T {
        let execution = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the graph is installed");
        let processor = execution
            .node_tasks
            .get(unit)
            .assured("the server runs the processor");
        read(processor)
    }

    async fn install_revision(&self, scheduled: Option<ScheduledDomain>) {
        let installed =
            self.runtime
                .rebuild_domain_from_schedule(&self.local, &self.domain, scheduled, false);
        timeout(WAIT, installed)
            .await
            .assured("the graph installs in time")
            .assured("the graph installs");
    }

    /// Start the ingestors of the installed graph, as production does after it installed one.
    pub(super) async fn start_ingestors(&self) {
        timeout(WAIT, self.runtime.start_running_domain_ingestors())
            .await
            .assured("the ingestors start in time")
            .assured("the ingestors start");
    }

    /// Have the graph do something it remembers, wherever [`changed_by_work`] says so.
    pub(super) async fn work(&self) {
        self.send("incoming", "acme").await;
        self.send("latest", "acme").await;
        self.commit_offset(7);
        // A relay acknowledges a record before it keeps its row, and nothing acknowledges to the
        // test what lies behind the deduplicator.
        let latest = unit(ModelKind::Relay, "latest");
        let repartition = unit(ModelKind::Reingestor, "repartition");
        let waiting = unit(ModelKind::Reorderer, "waiting");
        until(|| {
            self.holds_row(&latest)
                && self.has_changed(&repartition, RuntimeStateKind::BranchAggregated)
                && self.has_changed(&waiting, RuntimeStateKind::BranchAggregated)
                && self.has_changed(&waiting, RuntimeStateKind::Reorderer)
        })
        .await;
    }

    /// Send a record of `tenant` into the relay `relay`, and wait until the graph has taken it in.
    async fn send(&self, relay: &str, tenant: &str) {
        let relay = named::<RelayName>(relay);
        let services = {
            let execution = self
                .runtime
                .inner
                .executions
                .get(&self.domain)
                .assured("the graph is installed");
            let routing = execution.routing.published_snapshot();
            routing
                .relay_services
                .get(&relay)
                .assured("the graph has the relay")
                .clone()
        };
        let (acks, completion) = AckSet::root();
        let row = test_runtime_row([(
            "tenant".to_string(),
            RuntimeValue::String(tenant.to_string()),
        )]);
        let schema = test_schema(&[("tenant", ParseAsType::String)]);
        let batch = RelayRecordBatch::single(schema, None, row, acks.clone())
            .assured("a one-row batch builds");
        assert!(
            self.runtime
                .ingest_stream_boundary_message(
                    &self.domain,
                    &relay,
                    &services,
                    &batch,
                    self.runtime.executor(),
                    OwnerEntry::Produced,
                )
                .await
                .is_ok(),
            "the relay takes the record in"
        );
        acks.ack_success();
        let taken = timeout(WAIT, completion.wait())
            .await
            .assured("the graph answers for the record in time");
        assert_eq!(taken, AckOutcome::Ack);
    }

    /// Commit `offset` as the last one the domain read of partition 0 of the topic.
    fn commit_offset(&self, offset: i64) {
        let source = unit(ModelKind::Ingestor, "source");
        let state = self
            .state(&source, RuntimeStateKind::KafkaOffset)
            .assured("the owner keeps the unit's offsets");
        let ReplicatedState::KafkaOffset(state) = state.as_ref() else {
            panic!("a Kafka reader of the domain's offsets keeps them");
        };
        ReplicatedKafkaOffsetState::current_originator(state)
            .assured("the owner commits offsets")
            .apply_committed_offset(&DomainOffsetPosition {
                topic: TOPIC.to_string(),
                partition: 0,
                offset,
            })
            .assured("the owner keeps its assignment");
    }

    /// Whether the relay unit `unit` holds a row.
    pub(super) fn holds_row(&self, unit: &NodeUnitRef) -> bool {
        match self
            .state(unit, RuntimeStateKind::MaterializedRelay)
            .as_deref()
        {
            Some(ReplicatedState::MaterializedRelay(state)) => {
                ReplicatedMaterializedRelayState::read(state).holds_row(&None)
            }
            Some(_) => panic!("the test asks a relay for its row"),
            None => false,
        }
    }

    /// Every unit of the installed graph that keeps something with a saved form.
    pub(super) fn state_keepers(&self) -> Vec<StateKeeper> {
        let execution = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the graph is installed");
        let mut keepers = Vec::new();
        for (node, declared) in &execution.revision.nodes {
            let mut kinds = Vec::new();
            for (_, kind) in Runtime::replicated_states(declared) {
                kinds.push(kind);
            }
            if kinds.is_empty() {
                continue;
            }
            for unit in declared.units.keys() {
                keepers.push(StateKeeper {
                    unit: NodeUnitRef::new(node.clone(), *unit),
                    kinds: kinds.clone(),
                });
            }
        }
        keepers
    }

    pub(super) fn store(&self) -> &RuntimeStateStore {
        self.runtime
            .inner
            .state_store
            .as_ref()
            .assured("the server has a state store")
    }

    /// The history this server installed for the state of `unit`.
    pub(super) fn lineage(&self, unit: &NodeUnitRef) -> CheckpointLineage {
        self.runtime
            .installed_assignment(&self.domain, unit)
            .assured("the unit is installed")
            .checkpoint_lineage
    }

    /// Where `unit` keeps the state `kind`: the one branch an unparametrized graph has, when the
    /// unit keeps the state for each branch.
    pub(super) fn placement(
        &self,
        unit: &NodeUnitRef,
        kind: RuntimeStateKind,
    ) -> RuntimeStatePlacement {
        self.runtime
            .copied_unit_state(&self.domain, unit, kind)
            .assured("the unit is installed")
    }

    /// The state `kind` of `unit` in this server's memory.
    pub(super) fn state(
        &self,
        unit: &NodeUnitRef,
        kind: RuntimeStateKind,
    ) -> Option<StdArc<ReplicatedState>> {
        self.runtime
            .inner
            .state_replication_routing
            .resolve(&self.placement(unit, kind))?
            .state()
    }

    /// Whether the state `kind` of `unit` has ever changed in this server's memory.
    fn has_changed(&self, unit: &NodeUnitRef, kind: RuntimeStateKind) -> bool {
        self.held(unit, kind).is_some_and(|held| held.lsm > 0)
    }

    /// How far the state `kind` of `unit` has come in this server's memory.
    pub(super) fn held(
        &self,
        unit: &NodeUnitRef,
        kind: RuntimeStateKind,
    ) -> Option<CheckpointRevision> {
        match self.state(unit, kind)?.as_ref() {
            ReplicatedState::BranchAggregated(state) => Some(state.current_revision()),
            ReplicatedState::BranchLru(state) => {
                let newest = state.latest()?;
                Some(newest.revision())
            }
            ReplicatedState::Deduplicator(state) => Some(CheckpointRevision::new(
                state.placement.checkpoint_lineage.current(),
                state.generations.load().revision,
            )),
            ReplicatedState::KafkaOffset(state) => {
                Some(ReplicatedKafkaOffsetState::read(state).current_revision())
            }
            ReplicatedState::MaterializedRelay(state) => {
                Some(ReplicatedMaterializedRelayState::read(state).current_revision())
            }
            ReplicatedState::Reorderer(state) => Some(CheckpointRevision::new(
                state.placement.checkpoint_lineage.current(),
                state.generations.load().revision,
            )),
            ReplicatedState::Correlator(_)
            | ReplicatedState::Inferencer(_)
            | ReplicatedState::WasmProcessor(_)
            | ReplicatedState::WindowProcessor(_) => {
                panic!("the graph has no node that keeps this state")
            }
        }
    }

    /// The revision this server stores of the state `kind` of `unit`.
    pub(super) fn stored(
        &self,
        unit: &NodeUnitRef,
        kind: RuntimeStateKind,
    ) -> Option<CheckpointRevision> {
        self.stored_at(&self.placement(unit, kind))
    }

    /// The revision this server stores of the state placed at `placement`.
    pub(super) fn stored_at(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<CheckpointRevision> {
        self.store()
            .latest_checkpoint_revision(placement)
            .assured("the store reads back")
    }
}
