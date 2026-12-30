//! The unit of one processor on a server with a state store, for checks that run it in every
//! schedule.
//!
//! Layer: test harness.
//!
//! - **Owns.** The state database the schedules of a check share, which each of them finds empty, a
//!   server that runs the unit with its branches and all of their writers, the account of the
//!   records the unit answered, and what its branches publish of the rows they hold.
//! - **Depends on.** The runtime's installation of a schedule, the production loop of a processor's
//!   unit and a state store in a temporary directory.
//! - **Must not know.** What a sync concludes from any of it, or what disturbs the unit while one
//!   waits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    time::Duration,
};

use ahash::HashMap;
use fjall::Database;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_models::{
    CheckpointLineage, CheckpointRevision, ClusterNodeName, ClusterParameterChange,
    ClusterParameterUpdates, ClusterParameterValues, ClusterSchedule, DataPlaneSettingOverrides,
    DataPlaneSettings, DomainName, Model, ModelKind, NodeRef, NodeUnitRef, ParametrizerName,
    PartitionOwnership, Timestamp, Unit,
};
use nervix_primitives::{
    sync::{Arc, blocking, watch},
    task,
};
use nonzero_ext::nonzero;
use tempfile::TempDir;

use super::{
    UnitCopies, UnitSave,
    fixtures::{OWNER, models, placed},
};
use crate::{
    registry::{ExecutionRevision, PlannedClusterRevision},
    runtime::{
        AckOutcome, AckSet, BranchKey, BranchTemplate, DomainNodeUnitRef, DomainRoutingSnapshot,
        OwnershipHandoffResult, PersistedRuntimeStateEntry, PlacementTasks, ProcessorBranchHandoff,
        ProcessorRuntimeContext, RelayRecordBatch, ReorderKeyPart, Runtime, RuntimeEnvironment,
        RuntimeSettings, RuntimeStateKind, RuntimeStatePlacement, RuntimeStateStore,
        branch_lifecycle_state::ReplicatedBranchLifecycle,
        decode_branch_lru_snapshot,
        deduplicator::decode_deduplicator_snapshot,
        domain,
        entity_swap::{DeferredSwapWork, EntitySwapContext},
        entity_swap_restore::EntitySwapJournal,
        install_test_domain_revision, install_unpaced_test_domain, named,
        parametrizer_partition::TestBranchPartition,
        picked,
        processor_branch_task::UnitCheckpointPurpose,
        processor_unit_steps::deduplicator_branch_removal_tests::{
            deduplicator, unique_users, user_schema,
        },
        published_generation::Generation,
        relay_readers::KeptReaders,
        reorderer::held_copy::tests::{by_rank, holding_rows_for, row_schema},
        reorderer_state::{ReordererGeneration, ReplicatedReordererState},
        scheduled_node::ScheduledNodeTask,
        spawn_processor_node_runtime_with_handoffs,
        state_replication::{FollowedEntity, InProcessOwner, routing::ReplicatedState},
        string_branch_key,
        test_fixtures::{FreezingMove, processor_feed::ProcessorFeed},
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// Longer than any time the modeled clock lets pass, so a timer this far away never fires.
pub(super) const NEVER: Duration = Duration::from_secs(400 * 24 * 60 * 60);

/// So near that a timer fires as soon as the schedule comes to it, and past whenever the clock is
/// read again. With anything longer, how fast the host runs a schedule would decide what it does.
pub(super) const SOON: Duration = Duration::from_nanos(1);

/// The owner history the unit first runs in.
pub(super) const FIRST_HISTORY: CheckpointLineage = CheckpointLineage::new(10);

/// The one that follows it.
pub(super) const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(11);

/// The domain of the graph.
const DOMAIN: &str = "shop";

/// The graph. A unit's loop runs from a template of its own, so the graph only says which states
/// each unit keeps and where.
const GRAPH: [&str; 11] = [
    "CREATE SCHEMA tenant_key (tenant STRING)",
    "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 400d MAX BRANCHES 64 EVICT LRU",
    "CREATE SCHEMA known_user (user_id I64)",
    "CREATE RELAY orders SCHEMA known_user UNPARAMETRIZED",
    "CREATE RELAY unique_orders SCHEMA known_user UNPARAMETRIZED",
    "CREATE DEDUPLICATOR unique_users FROM orders DEDUPLICATE ON SCHEMA known_user INHERIT ALL \
     MAX TIME 10m UNPARAMETRIZED TO unique_orders INHERIT ALL FLUSH IMMEDIATE",
    "CREATE SCHEMA ranked_row (id I64, rank I64)",
    "CREATE SCHEMA row_rank (rank I64)",
    "CREATE RELAY incoming SCHEMA ranked_row UNPARAMETRIZED",
    "CREATE RELAY late SCHEMA ranked_row UNPARAMETRIZED",
    "CREATE REORDERER by_rank FROM incoming DETACHED BY SCHEMA row_rank INHERIT ALL MAX TIME 400d \
     UNPARAMETRIZED TO late INHERIT ALL FLUSH EACH 400d MAX BATCH SIZE 1MiB",
];

/// Which processor of the graph a server runs.
#[derive(Debug, Clone, Copy)]
pub(super) enum CheckedProcessor {
    /// The deduplicator, whose branches remember the user of every record they answered.
    Deduplicator,
    /// The reorderer, whose branches hold every row back for longer than any schedule lasts.
    Reorderer,
}

impl CheckedProcessor {
    fn node(self) -> NodeRef {
        match self {
            Self::Deduplicator => NodeRef::new(ModelKind::Deduplicator, deduplicator()),
            Self::Reorderer => NodeRef::new(ModelKind::Reorderer, by_rank()),
        }
    }

    /// What each of its branches keeps for the next one of its key.
    fn branch_state(self) -> RuntimeStateKind {
        match self {
            Self::Deduplicator => RuntimeStateKind::Deduplicator,
            Self::Reorderer => RuntimeStateKind::Reorderer,
        }
    }

    /// What its unit runs, over the relay it reads.
    fn template(self) -> BranchTemplate {
        match self {
            Self::Deduplicator => unique_users(),
            Self::Reorderer => holding_rows_for(NEVER),
        }
    }
}

/// The state database a server of every schedule opens. Opening one forces files to disk, so a check
/// opens it once, outside the model, and the server of each schedule first removes what the one
/// before it stored.
#[derive(Clone)]
pub(super) struct CheckStore {
    shared: Arc<SharedStore>,
}

struct SharedStore {
    database: Database,
    /// The Models of [`GRAPH`], parsed once for every schedule.
    graph: Vec<Model>,
    _directory: TempDir,
}

impl CheckStore {
    /// An empty store.
    pub(super) fn new() -> Self {
        let directory = tempfile::tempdir().assured("the check can create a state directory");
        let database = Database::builder(directory.path())
            .open()
            .assured("the state directory opens as a database");
        Self {
            shared: Arc::new(SharedStore {
                database,
                graph: models(&GRAPH),
                _directory: directory,
            }),
        }
    }

    /// The plan that has `owner` run the graph, and `replicas` keep copies of it.
    pub(super) fn plan(&self, owner: &str, replicas: &[&str]) -> PlannedClusterRevision {
        let graph = self.shared.graph.clone();
        let scheduled = placed(&domain(DOMAIN), graph, owner, replicas);
        PlannedClusterRevision::of(&ClusterSchedule::from_iter([scheduled]))
            .assured("the fixture schedules a complete domain")
    }

    /// The one server of a schedule over this store, `name`, which is to run the unit of `processor`.
    /// It holds no state, knows the domain and runs nothing of it yet.
    ///
    /// Its regular saves never come, until [`CheckedServer::save_every`] says otherwise, and a round
    /// of copies that failed is never repeated, so a check finds what such a repeat would hide. A
    /// branch publishes its first change at once, and every later one at most once per
    /// `publication_interval`.
    pub(super) fn server(
        &self,
        processor: CheckedProcessor,
        name: &str,
        publication_interval: Duration,
    ) -> CheckedServer {
        let environment = RuntimeEnvironment {
            db: Some(self.shared.database.clone()),
            ..RuntimeEnvironment::transient(Executor::default())
        };
        let mut settings = RuntimeSettings::resolve(Some(NEVER), None)
            .assured("the runtime settings declare no validation");
        settings.data_plane = DataPlaneSettings::resolve(DataPlaneSettingOverrides {
            state_publication_interval: Some(publication_interval),
            ..DataPlaneSettingOverrides::default()
        })
        .assured("the fixture's intervals are valid publication intervals");
        let runtime = Runtime::with_environment(environment, settings)
            .assured("the runtime opens its state store");
        let domain = domain(DOMAIN);
        install_unpaced_test_domain(&runtime, &domain);
        let server = CheckedServer {
            runtime,
            domain,
            name: named(name),
            processor,
            unit: NodeUnitRef::new(processor.node(), Unit::SINGLE),
        };
        server.forget_the_schedule_before();
        server.save_every(NEVER);
        server
    }
}

/// A server that owns the unit of its processor and runs it, and the relay the unit reads.
pub(super) struct OwnedUnit {
    pub(super) server: CheckedServer,
    pub(super) input: UnitInput,
}

impl OwnedUnit {
    /// The deduplicator's unit on [`OWNER`] over `store`, in [`FIRST_HISTORY`], with `replicas` to
    /// keep copies of it. A branch it begins beyond `most_branches` drives out the one that was idle
    /// the longest.
    pub(super) fn start(
        store: &CheckStore,
        replicas: &[&str],
        most_branches: Option<NonZeroUsize>,
    ) -> Self {
        Self::run(
            store,
            CheckedProcessor::Deduplicator,
            replicas,
            most_branches,
        )
    }

    /// The reorderer's unit on [`OWNER`] over `store`, in [`FIRST_HISTORY`] and without a replica,
    /// once the branch of each of `tenants` holds back one row. No source waits for an answer to
    /// them, so a planned move takes the unit for one that has no work left.
    pub(super) async fn holding_rows(store: &CheckStore, tenants: &[&str]) -> Self {
        let unit = Self::run(store, CheckedProcessor::Reorderer, &[], None);
        for tenant in tenants {
            task::consume_budget().await;
            unit.input.hand_row(tenant).await;
        }
        for tenant in tenants {
            task::consume_budget().await;
            unit.server.until_row_held(tenant).await;
        }
        unit
    }

    /// The schedule picks whether a branch publishes what it changes as soon as it can, or keeps
    /// every change after its first to itself until something asks for it.
    fn run(
        store: &CheckStore,
        processor: CheckedProcessor,
        replicas: &[&str],
        most_branches: Option<NonZeroUsize>,
    ) -> Self {
        let server = store.server(processor, OWNER, picked(&[NEVER, SOON]));
        let plan = store.plan(OWNER, replicas);
        server.install(&plan, FIRST_HISTORY);
        server.place_unit(&plan);
        let input = server.run_unit(most_branches, Vec::new());
        server.announce();
        Self { server, input }
    }
}

/// A server that follows the plans a check hands it, and runs the unit of its processor when it is
/// told to.
#[derive(Clone)]
pub(super) struct CheckedServer {
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    /// The name under which the cluster knows the server.
    pub(super) name: ClusterNodeName,
    processor: CheckedProcessor,
    /// The processor's one unit.
    pub(super) unit: NodeUnitRef,
}

impl CheckedServer {
    /// Removes the states that another schedule stored. The store keeps the newest copy of a state,
    /// so one of theirs could stand where this schedule has to have saved its own.
    fn forget_the_schedule_before(&self) {
        self.store()
            .purge_stale_state_identities(&self.domain, &HashMap::default())
            .expect("the store forgets the states that no plan places");
    }

    /// Learns that the owner `plan` gives the unit runs it in `history`.
    pub(super) fn follow_history(&self, plan: &PlannedClusterRevision, history: CheckpointLineage) {
        let unit = DomainNodeUnitRef::new(self.unit.node.in_domain(&self.domain), self.unit.unit);
        self.runtime.install_checkpoint_lineages(
            &BTreeMap::from([(unit, history)]),
            plan,
            &self.name,
        );
    }

    /// Installs `plan`, whose owner runs the unit in `history`, with nothing of the unit running
    /// yet.
    pub(super) fn install(&self, plan: &PlannedClusterRevision, history: CheckpointLineage) {
        self.follow_history(plan, history);
        let revision = self.revision_of(plan);
        self.runtime.install_state_identities(&revision);
        install_test_domain_revision(
            &self.runtime,
            &self.domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
    }

    /// Starts what the assignment `plan` gives this server runs beside the unit's loop: on the
    /// unit's owner, the writer of its metric totals.
    pub(super) fn place_unit(&self, plan: &PlannedClusterRevision) {
        let revision = self.revision_of(plan);
        let node = revision
            .nodes
            .get(&self.unit.node)
            .assured("the fixture's graph has the processor");
        let placement = self
            .runtime
            .build_scheduled_node_placement(
                &self.domain,
                &self.shutdown(),
                node,
                &self.name,
                None,
                None,
            )
            .assured("the installed plan names the unit's identity");
        let mut execution = self
            .runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the check installed a plan first");
        for (unit, tasks) in placement.tasks {
            execution
                .placement_tasks
                .insert(NodeUnitRef::new(self.unit.node.clone(), unit), tasks);
        }
    }

    /// Starts the unit's loop with the branches that `handoffs` bring, over a relay of its own.
    pub(super) fn run_unit(
        &self,
        most_branches: Option<NonZeroUsize>,
        handoffs: Vec<ProcessorBranchHandoff>,
    ) -> UnitInput {
        let parametrizer = named::<ParametrizerName>("by_tenant");
        let partition =
            match self
                .runtime
                .installed_branch_partition(&self.domain, &parametrizer, Unit::SINGLE)
            {
                Some(service) => TestBranchPartition { service },
                None => self.runtime.install_test_owned_branch_partition_with_limit(
                    &self.domain,
                    &parametrizer,
                    Unit::SINGLE,
                    self.name.clone(),
                    most_branches.unwrap_or(nonzero!(64_usize)),
                ),
            };
        let mut template = self.processor.template();
        template.parametrizer = Some(parametrizer);
        template.branch_max_branches = most_branches;
        let input = template.root_relay.clone();
        let relay = ProcessorFeed::of_tenants(&self.runtime, &self.domain, &input, 4);
        let task = spawn_processor_node_runtime_with_handoffs(
            ProcessorRuntimeContext::new(self.runtime.clone(), self.domain.clone()),
            &self.shutdown(),
            template,
            vec![relay.input(&self.unit)],
            handoffs,
            NEVER,
        );
        let replaced = self
            .runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the check installed a plan first")
            .node_tasks
            .insert(self.unit.clone(), task);
        assert!(replaced.is_none(), "a unit runs one loop at a time");
        UnitInput {
            relay,
            partition,
            next_placed_ns: Arc::new(blocking::Mutex::new(1)),
        }
    }

    /// Starts the task that keeps this server's copy of the unit's branches and tells `copies` of
    /// each round, as a server does for a unit it replicates. The task asks `owner`, which runs the
    /// unit in the same process.
    pub(super) fn copy_branches_of(&self, owner: &CheckedServer, copies: UnitCopies) {
        let list = self.branch_list_placement();
        let lifecycle = self.runtime.replicated_branch_lifecycle(&list);
        let asked = InProcessOwner::new(
            owner.runtime.clone(),
            owner.name.clone(),
            self.runtime.clone(),
            self.name.clone(),
        );
        let task = task::spawn({
            let runtime = self.runtime.clone();
            let copies = copies.clone();
            let shutdown = self.shutdown().subscribe();
            let branch_state = self.processor.branch_state();
            async move {
                let followed = FollowedEntity {
                    branch_lru: list,
                    lifecycle,
                    branch_states: Some(branch_state),
                    copies,
                };
                runtime
                    .follow_branch_states(&asked, &followed, shutdown)
                    .await;
            }
        });
        let mut execution = self
            .runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the check installed a plan first");
        let tasks = execution
            .placement_tasks
            .entry(self.unit.clone())
            .or_default();
        assert!(
            tasks.branch_copies.replace(task).is_none(),
            "one task copies a unit's branches at a time"
        );
        tasks.copies = copies;
    }

    /// Takes every task that keeps the unit's states out of the installed execution, for the check to
    /// end.
    pub(super) fn take_placement(&self) -> PlacementTasks {
        self.runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the check installed a plan first")
            .placement_tasks
            .remove(&self.unit)
            .assured("the check placed the unit's tasks")
    }

    /// Takes only the task that copies the unit's branches, and leaves the unit's place with its
    /// other tasks.
    pub(super) fn take_branch_copies(&self) -> ReplacedCopies {
        let mut execution = self
            .runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the check installed a plan first");
        let tasks = execution
            .placement_tasks
            .get_mut(&self.unit)
            .assured("the check placed the unit's tasks");
        ReplacedCopies {
            task: tasks
                .branch_copies
                .take()
                .assured("the check started the task that copies the unit's branches"),
            copies: tasks.copies.clone(),
        }
    }

    /// The list of the unit's branches that this server keeps, whether it runs them or copies them.
    pub(super) fn branch_list(&self) -> Arc<ReplicatedBranchLifecycle> {
        self.runtime
            .replicated_branch_lifecycle(&self.branch_list_placement())
    }

    /// Ends the unit's loop, which hands over every branch it runs.
    pub(super) async fn hand_over(&self) -> Vec<ProcessorBranchHandoff> {
        let ended = self
            .runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the check installed a plan first")
            .node_tasks
            .remove(&self.unit)
            .assured("the check started the unit's loop");
        ended
            .handoff()
            .await
            .expect("the unit hands its branches over")
    }

    /// Begins a planned move of the unit, which freezes the unit once it has no work left.
    pub(super) async fn begin_move(&self) -> FreezingMove {
        let unit = DomainNodeUnitRef::new(self.unit.node.in_domain(&self.domain), self.unit.unit);
        loop {
            task::consume_budget().await;
            if let Some(begun) = FreezingMove::begin(&self.runtime, &unit) {
                return begun;
            }
            task::yield_now().await;
        }
    }

    /// Has the unit's branches hand over one after another, as a planned move does with the `purpose`
    /// it has once it captures the unit's state.
    pub(super) async fn capture(
        &self,
        purpose: UnitCheckpointPurpose,
    ) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
        let commands = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the check installed a plan first")
            .node_tasks
            .get(&self.unit)
            .assured("the check started the unit's loop")
            .commands
            .clone();
        ScheduledNodeTask::checkpoint_via(&commands, purpose).await
    }

    /// Follows `plan`, which gives the unit another owner or other replicas, in the order in which a
    /// server applies one, up to the announcement: that is [`Self::announce`].
    pub(super) async fn reassign(&self, plan: &PlannedClusterRevision, history: CheckpointLineage) {
        self.follow_history(plan, history);
        let revision = self.revision_of(plan);
        self.runtime.install_state_identities(&revision);
        self.runtime
            .rebind_reassigned_nodes(
                EntitySwapContext {
                    domain: &self.domain,
                    revision: &revision,
                    installed: None,
                    local_node_id: Some(&self.name),
                },
                std::slice::from_ref(&self.unit.node),
                &BTreeSet::new(),
                &mut EntitySwapJournal::new(None, KeptReaders::default()),
                &mut DeferredSwapWork::default(),
            )
            .await
            .expect("the server takes the unit's new assignment");
        let mut execution = self
            .runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the check installed a plan first");
        execution.revision = revision;
        execution.routing.publish();
    }

    /// Announces what the server installed last, as it does once its tasks are in place.
    pub(super) fn announce(&self) {
        self.runtime.announce_installed_revision(&self.domain);
    }

    /// Commits that every server saves on its own each time `interval` passed.
    pub(super) fn save_every(&self, interval: Duration) {
        let committed = ClusterParameterValues::default()
            .changed(
                &ClusterParameterUpdates::try_from(vec![
                    ClusterParameterChange::StateSnapshotInterval(interval),
                    ClusterParameterChange::OwnershipHandoffPollInterval(NEVER),
                ])
                .assured("two different parameters make a complete update"),
            )
            .assured("the fixture's intervals are valid cluster parameters");
        self.runtime.install_cluster_parameters(committed);
    }

    /// The unit as a sync asks for it whose question names `history`.
    pub(super) fn asked(&self, history: CheckpointLineage) -> UnitSave<'_> {
        UnitSave {
            server: &self.name,
            domain: &self.domain,
            unit: &self.unit,
            ownership: PartitionOwnership::OneServer { lineage: history },
            durable: false,
        }
    }

    /// Ends everything the server runs of the domain, as a stop does, last writes included.
    pub(super) async fn stop(&self) {
        self.runtime
            .abort_domain_execution_start(&self.domain)
            .await;
        self.runtime.inner.state_replication_tasks.close();
        self.runtime.inner.state_replication_tasks.wait().await;
    }

    /// Asserts that the store holds every user of `answered`, in the copy of the branch it was
    /// answered in, and that the stored list of the unit's branches names that branch.
    pub(super) fn assert_stores(&self, answered: &UsersByTenant) {
        for (tenant, users) in answered {
            assert!(
                self.lists_branch_of(tenant),
                "the stored list names the branch of {tenant}, which answered {users:?}"
            );
            let stored = self.stored_users(tenant);
            assert!(
                stored.is_superset(users),
                "the store holds {stored:?} of {tenant}, which answered {users:?}"
            );
        }
    }

    /// Asserts that the newest copy of the branch of each of `tenants`, the one a replica gets, has the
    /// row the branch holds back, and that the store has that copy.
    pub(super) fn assert_stores_rows_of(&self, tenants: &[&str]) {
        for tenant in tenants {
            let held = self
                .held_rows(tenant)
                .assured("a branch that holds a row keeps a copy of it");
            let newest = held.generations.load();
            assert!(
                has_rows(&newest),
                "the newest copy of the branch of {tenant} lacks the row the branch holds back"
            );
            let key = string_branch_key("tenant", tenant);
            let stored = self
                .stored(RuntimeStateKind::Reorderer, key)
                .map(|copy| copy.lsm);
            assert_eq!(
                stored,
                Some(newest.revision),
                "the store has the newest copy of the branch of {tenant}"
            );
        }
    }

    /// Waits until the branch of `tenant` holds back a row, published or not.
    async fn until_row_held(&self, tenant: &str) {
        loop {
            task::consume_budget().await;
            if let Some(held) = self.held_rows(tenant)
                && (held.generations.is_live_dirty() || has_rows(&held.generations.load()))
            {
                return;
            }
            task::yield_now().await;
        }
    }

    /// What this server keeps of the rows that the branch of `tenant` holds back, once the branch
    /// began.
    fn held_rows(&self, tenant: &str) -> Option<Arc<ReplicatedReordererState>> {
        let key = string_branch_key("tenant", tenant);
        let placement = self.placement(RuntimeStateKind::Reorderer, key);
        let route = self
            .runtime
            .inner
            .state_replication_routing
            .resolve(&placement)?;
        let state = route.state()?;
        let ReplicatedState::Reorderer(held) = state.as_ref() else {
            panic!("a reorderer keeps the rows it holds back");
        };
        Some(held.clone())
    }

    /// The revision of the list of the unit's branches that this server told its replicas of last. An
    /// owner tells them of a new branch before it answers the branch's first record.
    pub(super) fn list_revision(&self) -> Option<CheckpointRevision> {
        self.branch_list().offered().map(|list| list.revision())
    }

    /// The users in the stored copy of the branch of `tenant`, none when the store holds no copy.
    fn stored_users(&self, tenant: &str) -> BTreeSet<i64> {
        let key = string_branch_key("tenant", tenant);
        let Some(copy) = self.stored(RuntimeStateKind::Deduplicator, key) else {
            return BTreeSet::new();
        };
        let saved = decode_deduplicator_snapshot(&copy.payload)
            .expect("the stored copy of a branch decodes");
        let mut users = BTreeSet::new();
        for (key, _) in saved.recent_keys.iter() {
            let [ReorderKeyPart::Int64(user)] = key.parts() else {
                panic!("the deduplicator is keyed by one integer, not by {key:?}");
            };
            users.insert(*user);
        }
        users
    }

    /// Whether the stored list of the unit's branches names the branch of `tenant`. No check gives
    /// the unit more than three.
    fn lists_branch_of(&self, tenant: &str) -> bool {
        let Some(list) = self.stored(RuntimeStateKind::BranchLru, None) else {
            return false;
        };
        let branches = decode_branch_lru_snapshot(&list.payload).expect("the stored list decodes");
        let key = string_branch_key("tenant", tenant);
        branches.iter().any(|branch| branch.key == key)
    }

    /// What the store holds of the unit's state of kind `state` for `branch`.
    fn stored(
        &self,
        state: RuntimeStateKind,
        branch: Option<BranchKey>,
    ) -> Option<PersistedRuntimeStateEntry> {
        self.store()
            .latest_snapshot(&self.placement(state, branch))
            .expect("the store reads what it holds")
    }

    fn store(&self) -> &RuntimeStateStore {
        self.runtime
            .inner
            .state_store
            .as_ref()
            .assured("the fixture gives every server a state store")
    }

    fn branch_list_placement(&self) -> RuntimeStatePlacement {
        self.placement(RuntimeStateKind::BranchLru, None)
    }

    /// Where the unit's state of kind `state` for `branch` is placed.
    fn placement(
        &self,
        state: RuntimeStateKind,
        branch: Option<BranchKey>,
    ) -> RuntimeStatePlacement {
        self.runtime
            .owner_state_placement_for_unit(
                &self.domain,
                state,
                self.unit.node.kind,
                self.unit.node.identifier.clone(),
                self.unit.unit,
                branch,
            )
            .assured("the installed plan names the unit's identity")
    }

    fn revision_of(&self, plan: &PlannedClusterRevision) -> Arc<ExecutionRevision> {
        plan.domains
            .get(&self.domain)
            .assured("the check plans its own domain")
            .revision
            .clone()
    }

    /// What tells the installed execution to stop, which everything the unit runs listens to.
    fn shutdown(&self) -> watch::Sender<bool> {
        self.runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the check installed a plan first")
            .shutdown
            .clone()
    }
}

/// The task that copied a unit's branches, taken from its place to be replaced.
pub(super) struct ReplacedCopies {
    pub(super) task: task::JoinHandle<()>,
    /// Where every task that copies the unit tells a sync that it finished a round.
    pub(super) copies: UnitCopies,
}

/// The relay that a unit's loop reads. The loop ends with the last clone, so a check keeps one for as
/// long as the unit is to run.
#[derive(Clone)]
pub(super) struct UnitInput {
    relay: ProcessorFeed,
    partition: TestBranchPartition,
    next_placed_ns: Arc<blocking::Mutex<i64>>,
}

impl UnitInput {
    async fn place(&self, key: &Option<BranchKey>) {
        if let Some(branch) = key.as_ref() {
            let at = {
                let mut next = self.next_placed_ns.lock();
                let current = *next;
                *next = current.checked_add(1).assured("test timestamps fit i64");
                Timestamp::from_unix_nanos(current)
            };
            let _ = self.partition.place(branch, at).await;
        }
    }

    /// Hands the unit one record of `user` for the branch of `tenant`, and notes it in `answered`
    /// once the unit answered it, which it does only after the branch remembers the user.
    pub(super) async fn send(&self, tenant: &'static str, user: i64, answered: &AnsweredUsers) {
        let (acks, answer) = AckSet::root();
        let row = test_runtime_row([("user_id".to_string(), RuntimeValue::I64(user))]);
        let key = string_branch_key("tenant", tenant);
        self.place(&key).await;
        let record = RelayRecordBatch::single(user_schema(), key, row, acks)
            .assured("one test row forms a relay batch");
        self.relay.publish(record).await;
        assert_eq!(
            answer.wait().await,
            AckOutcome::Ack,
            "the deduplicator takes the record in"
        );
        answered.note(tenant, user);
    }

    /// Hands the unit one row for the branch of `tenant`. No source waits for an answer to it, so this
    /// returns before the branch has it.
    async fn hand_row(&self, tenant: &str) {
        let row = test_runtime_row([
            ("id".to_string(), RuntimeValue::I64(1)),
            ("rank".to_string(), RuntimeValue::I64(1)),
        ]);
        let key = string_branch_key("tenant", tenant);
        self.place(&key).await;
        let record = RelayRecordBatch::single(row_schema(), key, row, AckSet::empty())
            .assured("one test row forms a relay batch");
        self.relay.publish(record).await;
    }
}

/// Whether `copy` has a row that its branch holds back.
fn has_rows(copy: &Generation<Option<ReordererGeneration>>) -> bool {
    match &copy.value {
        Some(held) => held.holds_rows(),
        None => false,
    }
}

/// Users, by the tenant whose branch remembers them.
pub(super) type UsersByTenant = BTreeMap<&'static str, BTreeSet<i64>>;

/// The records the unit answered.
#[derive(Clone, Default)]
pub(super) struct AnsweredUsers {
    noted: Arc<blocking::Mutex<UsersByTenant>>,
}

impl AnsweredUsers {
    fn note(&self, tenant: &'static str, user: i64) {
        self.noted.lock().entry(tenant).or_default().insert(user);
    }

    /// The records answered until now.
    pub(super) fn by_now(&self) -> UsersByTenant {
        self.noted.lock().clone()
    }
}
