//! A graph node of one test runtime, and the pages a test reads of its state tables.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** What a page read asks the runtime for beside the state itself: the node and its
//!   units in the installed revision, the branch table of its partition, the plan its unit runs by,
//!   and a unit task that has restored. Also a materialized relay with its records, whose table,
//!   counts and transfer several modules test.
//! - **Depends on.** The page reader, the runtime and its test fixtures.
//! - **Must not know.** What a processor keeps.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::BTreeMap,
    num::{NonZeroU64, NonZeroUsize},
    ops::Bound,
    path::Path,
    pin::Pin,
    time::Duration,
};

use ahash::HashMap;
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use error_stack::Report;
use indexmap::IndexMap;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{
    CpuSemaphore, ExecutionOverrides, ExecutionSettings, Executor, MemoryClass, Reservation,
};
use nervix_interconnect::StateTableCopies;
use nervix_models::{
    AckMode, CheckpointLineage, ClusterNodeName, DomainName, ModelKind, ModelName, NodeRef,
    NodeUnitRef, OwnershipStateRecoveryOutcome, OwnershipTransition, ParametrizerPartitionEpoch,
    ParseAsType, PartitionEpochNumber, ProcessorStateSection, RelayName, ResolvedParametrization,
    ScheduledUnit, SchemaField, SchemaFingerprint, StateInspectionCounts, StatePartitioning,
    StateSnapshotInterval, StateTableReach, StateTableRef, Timestamp, Unit,
};
use nervix_primitives::{
    sync::{Arc, StdArc, mpsc, watch},
    time::{Instant, timeout},
};

use super::{
    ReadProgress, RemoteStateTableReply, StateTablePage, StateTablePageBounds, StateTableRead,
    StateTableReply, StateTableSeek, keys::PageBranches,
};
use crate::{
    registry::{
        ExecutionNode, ExecutionUnit, ParametrizedProcessorNodeSpec,
        ParametrizedProcessorOperationSpec, ParametrizedProcessorOutputsSpec,
        ParametrizedProcessorSpec,
    },
    runtime::{
        BranchKey, CompiledSchema, DomainRoutingSnapshot, MaterializedRelayStateAssignment,
        MaterializedRelayStateOriginator, ProcessorUnitRead, ProcessorUnitRevision,
        PublishedProcessorPlan, RelayProcessorOperationTemplate, Runtime,
        RuntimeMaterializedRelaySpec, RuntimeStateKind, RuntimeStatePlacement, ScheduledNodeTask,
        UnitCourse, UnitRestore, UnitTenure, VmSchemaSensitivity, domain, expression,
        install_test_domain_revision, install_unpaced_test_domain, junction_branch_template,
        materialized_snapshot::{MaterializedGeneration, MaterializedGenerationRecord},
        named,
        parametrizer_partition::TestBranchPartition,
        processor_branch_task::PROCESSOR_UNIT_READ_CAPACITY,
        processor_state_inspection::{ProcessorStatePageError, ProcessorStateTableFilter},
        publish_state_identity,
        state_inspection_exchange::stream_state_table_page,
        state_store::generation::CheckpointMetadata,
        state_table_filter::{CompiledStateTableFilter, StateTableKey, StateTableScopes},
        string_branch_key, test_execution_revision,
        test_fixtures::CpuPlace,
        test_parametrization, test_schema,
    },
    runtime_schema::{RuntimeRow, RuntimeValue, test_runtime_row},
};

/// How long a page has that is not to run out of time. No test waits for it to pass.
const AMPLE: Duration = Duration::from_secs(600);

/// How long anything a test waits for may take on a busy host.
pub(in crate::runtime) const PATIENCE: Duration = Duration::from_secs(30);

/// The schema identity every test node is installed with.
const SCHEMA: [u8; 32] = [7; 32];

/// The parametrizer of a test node with branches.
const PARAMETRIZER: &str = "test_branch";

/// How many partitions a test node has installed a unit for. No test reads one beyond them.
const PARTITIONS: u32 = 8;

fn tenant_parametrization() -> ResolvedParametrization {
    test_parametrization(&[("tenant", ParseAsType::String)])
}

/// The cluster node a test's runtime stands for.
fn this_node() -> ClusterNodeName {
    ClusterNodeName::parse("node-1").assured("the fixture's node name is valid")
}

/// How the committed state places every unit of a test node: on the test's own cluster node, where
/// it has always been.
fn placed_here() -> ScheduledUnit {
    ScheduledUnit {
        primary_node: Some(this_node()),
        assigned_nodes: vec![this_node()],
        ownership_transition: None,
        wasm_state_generations: None,
        wasm_state_reset: None,
        wasm_state_recoveries: None,
    }
}

/// The same for a unit that came to the test's cluster node by the move `id`.
pub(in crate::runtime) fn moved_here(id: &str) -> ScheduledUnit {
    let mut placed = placed_here();
    placed.ownership_transition = Some(OwnershipTransition {
        id: id.to_owned(),
        source: ClusterNodeName::parse("node-2").assured("the fixture's node name is valid"),
        destination: this_node(),
        state_recovery: OwnershipStateRecoveryOutcome::Complete,
        resets: Vec::new(),
    });
    placed
}

/// The key of the branch whose `tenant` is `name`, as a test partition lists it.
pub(in crate::runtime) fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).assured("one field forms a branch key")
}

/// The `tenant` of the branch `key` names, or no text for state without branches.
pub(in crate::runtime) fn tenant_of(key: Option<&BranchKey>) -> String {
    let Some(key) = key else {
        return String::new();
    };
    match key.field_value("tenant") {
        Some(RuntimeValue::String(tenant)) => tenant.clone(),
        other => panic!("a test branch has a text for its tenant, not {other:?}"),
    }
}

/// One column of a state table.
pub(in crate::runtime) fn column(name: &str, ty: ParseAsType) -> SchemaField {
    SchemaField {
        name: named(name),
        ty,
        optional: false,
        sensitive: false,
    }
}

/// The layout of a state table with these columns, as a read's coordinator gives it to an owner.
pub(in crate::runtime) fn layout(columns: &[SchemaField]) -> StdArc<Schema> {
    StdArc::new(SchemaField::arrow_schema(columns))
}

/// A runtime that keeps its state in a store under `directory`.
pub(in crate::runtime) fn persistent_runtime(directory: &Path) -> Runtime {
    let database = fjall::Database::builder(directory)
        .open()
        .assured("a test's own directory opens as a database");
    Runtime::with_persistence(Some(database), StateSnapshotInterval::DEFAULT)
        .assured("the runtime opens its state store")
}

/// The executor of a node with 8 GiB of memory and the declared defaults. Its bulk class, a
/// thirty-second of that, holds the gathered columns, selection views and run records of a page at
/// the session's transfer bound.
pub(in crate::runtime) fn executor_for_whole_pages() -> Executor {
    let settings = ExecutionSettings::resolve(
        ExecutionOverrides::default(),
        None,
        NonZeroU64::new(8 * 1024 * 1024 * 1024),
    );
    let config = settings
        .assured("the declared defaults resolve for an 8 GiB node")
        .config();
    Executor::new(config).assured("the resolved budgets hold their operations")
}

/// Holds every free byte of `class` but `room`.
pub(in crate::runtime) fn hold_all_but(
    executor: &Executor,
    class: MemoryClass,
    room: u64,
) -> Reservation {
    let free = executor.memory(class).available_bytes();
    let held = free
        .checked_sub(room)
        .assured("the class has more room than the test leaves");
    executor
        .try_reserve(class, held)
        .assured("the class has the room it reported")
}

/// Runs `work` until a job of it waits for the control permit of `executor`, which a test holds.
pub(in crate::runtime) async fn until_it_waits_for_the_permit(
    executor: &Executor,
    mut work: Pin<&mut impl Future>,
) {
    let control = CpuPlace::from(CpuSemaphore::Control);
    let before = control.waiting(&executor.snapshot());
    for _ in 0..1024 {
        nervix_primitives::task::consume_budget().await;
        let polled = futures_util::poll!(work.as_mut());
        assert!(
            polled.is_pending(),
            "the work ended without the permit it needs"
        );
        if control.waiting(&executor.snapshot()) > before {
            return;
        }
        nervix_primitives::task::yield_now().await;
    }
    panic!("the work never came to wait for the permit");
}

/// A graph node that one test runtime runs as a single unit.
pub(in crate::runtime) struct TableNode {
    pub(in crate::runtime) runtime: Runtime,
    pub(in crate::runtime) domain: DomainName,
    pub(in crate::runtime) node: NodeRef,
    /// How the committed state places the units of the node.
    placed: ScheduledUnit,
    /// How the installed revision divides the node's state.
    partitioning: StatePartitioning,
    /// The branches of a node with one partition.
    partition: Option<TestBranchPartition>,
    /// What the unit says about its restore. A unit that dropped it has ended.
    pub(in crate::runtime) restore: watch::Sender<UnitRestore>,
    /// What the unit is asked about the rows it holds, until a test takes it to answer.
    reads: Option<mpsc::Receiver<ProcessorUnitRead>>,
}

impl TableNode {
    /// Installs a node without branches.
    pub(in crate::runtime) fn unparametrized(
        runtime: Runtime,
        kind: ModelKind,
        name: &str,
    ) -> Self {
        let parametrization = ResolvedParametrization::unparametrized();
        Self::install(runtime, kind, name, parametrization, None)
    }

    /// Installs a node parametrized by `tenant`, whose partition lists `tenants`.
    pub(in crate::runtime) fn of_tenants<'a>(
        runtime: Runtime,
        kind: ModelKind,
        name: &str,
        tenants: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        let mut node = Self::without_partition(runtime, kind, name);
        node.partition = Some(node.runtime.install_test_branch_partition(
            &node.domain,
            &named(PARAMETRIZER),
            Unit::SINGLE,
            this_node(),
            tenants.into_iter().map(|name| (tenant(name), 1)),
        ));
        node
    }

    /// Installs a node parametrized by `tenant` whose keys move between partitions, or have moved,
    /// as `epoch` says. `tables` lists the branches of every partition this node follows.
    pub(in crate::runtime) fn of_partitions(
        runtime: Runtime,
        kind: ModelKind,
        name: &str,
        epoch: ParametrizerPartitionEpoch,
        tables: impl IntoIterator<Item = (Unit, Vec<BranchKey>)>,
    ) -> Self {
        let tables: Vec<(Unit, Vec<BranchKey>)> = tables.into_iter().collect();
        let holding = if epoch.transition.is_some() {
            let mut holding = epoch.holding_units();
            for (unit, _) in &tables {
                if !epoch.partitions.schedules(*unit) && !holding.contains(unit) {
                    holding.push(*unit);
                }
            }
            holding
        } else {
            Vec::new()
        };
        let number = epoch.number;
        let node = Self::install(
            runtime,
            kind,
            name,
            tenant_parametrization(),
            Some((epoch, holding)),
        );
        for (unit, branches) in tables {
            let partition = node.install_partition(unit, number);
            partition.replace(1, branches.into_iter().map(|key| (key, 1)));
        }
        node
    }

    /// Installs partition `unit` of `epoch` in place of whichever one the node has there. It shows
    /// no table before the test sends the one its owner decides by.
    pub(in crate::runtime) fn install_partition(
        &self,
        unit: Unit,
        epoch: PartitionEpochNumber,
    ) -> TestBranchPartition {
        self.runtime.install_test_branch_partition_of_epoch(
            &self.domain,
            &named(PARAMETRIZER),
            unit,
            epoch,
            this_node(),
        )
    }

    /// The parametrizer whose partitions list the node's branches.
    #[cfg(feature = "shuttle")]
    pub(in crate::runtime) fn parametrizer(&self) -> nervix_models::ParametrizerName {
        named(PARAMETRIZER)
    }

    /// Has a unit of this node restore branches of partition `unit`. The table of the node may lack
    /// one of them, so the unit needs the owner's word about it. It ends before it asked for that.
    pub(in crate::runtime) fn restore_branches_of(&self, unit: Unit) {
        let parametrizer = named(PARAMETRIZER);
        let tables =
            self.runtime
                .followed_partition_tables(&self.domain, &parametrizer, unit, None);
        assert!(
            !tables.own.is_empty(),
            "the node follows the partition's owner"
        );
    }

    /// Installs a node parametrized by `tenant` as a stopped domain has it, without a partition.
    pub(in crate::runtime) fn without_partition(
        runtime: Runtime,
        kind: ModelKind,
        name: &str,
    ) -> Self {
        Self::install(runtime, kind, name, tenant_parametrization(), None)
    }

    fn install(
        runtime: Runtime,
        kind: ModelKind,
        name: &str,
        parametrization: ResolvedParametrization,
        epoch: Option<(ParametrizerPartitionEpoch, Vec<Unit>)>,
    ) -> Self {
        let mut epochs = BTreeMap::new();
        let mut partition_transition = None;
        if let Some((epoch, holding)) = epoch {
            if let Some(transition) = &epoch.transition {
                partition_transition = Some(crate::registry::NodePartitionTransition {
                    parametrizer: named(PARAMETRIZER),
                    epoch: epoch.number,
                    previous: transition.previous,
                    holding,
                });
            }
            epochs.insert(named(PARAMETRIZER), epoch);
        }
        let partitioning = StatePartitioning::of(Some(&parametrization), &epochs);
        let domain = domain("inspected");
        let identifier = named::<ModelName>(name);
        let node = NodeRef::new(kind, identifier.clone());
        install_unpaced_test_domain(&runtime, &domain);
        publish_state_identity(&runtime, &domain, kind, identifier.clone());
        let placed = placed_here();
        let mut units = IndexMap::new();
        units.insert(Unit::SINGLE, ExecutionUnit::from(&placed));
        for partition in 0..PARTITIONS {
            units.insert(Unit::partition(partition), ExecutionUnit::from(&placed));
        }
        let mut revision = test_execution_revision(&domain, Vec::new());
        let building = Arc::get_mut(&mut revision)
            .assured("the revision was built above and is not shared yet");
        building.nodes.insert(
            node.clone(),
            ExecutionNode {
                identifier,
                identity: node.clone(),
                resolved_parametrization: Some(parametrization),
                schema_fingerprint: SchemaFingerprint::from_digest(SCHEMA),
                inferencer_model: None,
                units,
                materialized_relay: kind == ModelKind::Relay,
                parametrizer: None,
                ownership_state_components: Vec::new(),
                gate_relays: Vec::new(),
                executes_on_every_cluster_node: false,
                partition_transition,
            },
        );
        building.partition_epochs = epochs;
        install_test_domain_revision(
            &runtime,
            &domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        let (commands, _untaken) = mpsc::channel(1);
        let (unit_reads, reads) = mpsc::channel(PROCESSOR_UNIT_READ_CAPACITY);
        let (restore, restored) = watch::channel(UnitRestore::Finished);
        let (course, _unwatched) = watch::channel(UnitCourse::RunsOn);
        let (tenure, _unasked) = watch::channel(UnitTenure::Stays);
        let unit = ScheduledNodeTask {
            commands,
            reads: unit_reads,
            restore: restored,
            change_turn: crate::runtime::state_change::ChangeTurn::of_new_task(),
            claim_turn: crate::runtime::partition_holdings::ClaimStepTurn::default(),
            course,
            tenure,
            task: nervix_primitives::task::spawn(std::future::pending()),
        };
        runtime
            .inner
            .executions
            .get_mut(&domain)
            .assured("the revision was installed above")
            .node_tasks
            .insert(NodeUnitRef::new(node.clone(), Unit::SINGLE), unit);
        Self {
            runtime,
            domain,
            node,
            placed,
            partitioning,
            partition: None,
            restore,
            reads: Some(reads),
        }
    }

    /// Installs the domain's next revision, in which `unit` of the node is placed as `placed` says.
    pub(in crate::runtime) fn install_unit(&self, unit: Unit, placed: &ScheduledUnit) {
        let mut execution = self
            .runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the fixture installed the domain");
        let revision = Arc::get_mut(&mut execution.revision)
            .assured("nothing but the installed domain keeps a test's revision");
        let node = revision.nodes.get_mut(&self.node);
        node.assured("the fixture installed the node")
            .units
            .insert(unit, ExecutionUnit::from(placed));
        drop(execution);
        self.runtime.announce_installed_revision(&self.domain);
    }

    /// Stops the domain on this node, which keeps the graph installed and runs none of it.
    fn stop(&self) {
        let mut execution = self
            .runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the fixture installed the domain");
        execution.routing.passive_only = true;
        drop(execution);
        self.route(|routing| routing.passive_only = true);
    }

    /// The table of the node's branches, whose owner's decisions a test publishes.
    pub(in crate::runtime) fn partition(&self) -> &TestBranchPartition {
        self.partition
            .as_ref()
            .assured("the test asks a parametrized node for its partition")
    }

    /// Takes what the unit is asked about the rows it holds, to answer it.
    pub(in crate::runtime) fn take_reads(&mut self) -> mpsc::Receiver<ProcessorUnitRead> {
        self.reads
            .take()
            .assured("one part of a test answers the unit's reads")
    }

    /// Where the node keeps its `state` of the branch `key`.
    pub(in crate::runtime) fn placement(
        &self,
        state: RuntimeStateKind,
        key: Option<BranchKey>,
    ) -> RuntimeStatePlacement {
        self.runtime
            .owner_state_placement_for_unit(
                &self.domain,
                state,
                self.node.kind,
                &self.node.identifier,
                Unit::SINGLE,
                key,
            )
            .assured("the fixture published the node's state identity")
    }

    /// Publishes the domain's routing as `change` leaves it.
    pub(in crate::runtime) fn route(&self, change: impl FnOnce(&mut DomainRoutingSnapshot)) {
        let routing = self
            .runtime
            .inner
            .domain_routings
            .get(&self.domain)
            .assured("the fixture installed the domain's routing");
        let mut changed = DomainRoutingSnapshot::clone(&routing.load());
        change(&mut changed);
        routing.store(StdArc::new(changed));
    }

    /// Installs the state that keeps the relay's records of `schema`: those of the whole unit, or
    /// of the one branch `key` names.
    pub(in crate::runtime) fn install_records(
        &self,
        schema: &CompiledSchema,
        key: Option<BranchKey>,
    ) -> InstalledRecords {
        let mut assignment = self.runtime.replicated_materialized_stream_state(
            self.placement(RuntimeStateKind::MaterializedRelay, key),
            schema.arrow_schema(),
            None,
            Vec::new(),
            None,
        );
        let state = assignment
            .originator
            .take()
            .assured("a local assignment originates its state");
        InstalledRecords {
            state,
            _assignment: assignment,
        }
    }

    /// Tells the domain's routing that the node is a relay whose records have `schema`, and where
    /// the states installed for it are read, if there are any.
    pub(in crate::runtime) fn route_records(&self, schema: &CompiledSchema) {
        let execution = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the fixture installed the domain");
        let parametrization = execution
            .revision
            .nodes
            .get(&self.node)
            .and_then(|node| node.resolved_parametrization.clone())
            .assured("the fixture installed the node with its parametrization");
        drop(execution);
        let spec = RuntimeMaterializedRelaySpec::new(
            schema.arrow_schema(),
            VmSchemaSensitivity::default(),
            parametrization,
        );
        let relay = RelayName::from(&self.node.identifier);
        self.route(|routing| {
            routing.materialized_stream_specs.insert(relay, spec);
            routing.materialized_stream_reads = self.runtime.materialized_relay_publications(
                &self.domain,
                &routing.materialized_stream_specs,
                &HashMap::default(),
            );
        });
    }

    /// Stops the domain after it stored `records` as the last copy this node keeps of the relay.
    pub(in crate::runtime) async fn stop_with_records<'a>(
        &self,
        schema: &CompiledSchema,
        records: impl IntoIterator<Item = (Option<&'a str>, RuntimeRow)>,
    ) {
        self.store_records(schema, records).await;
        self.stop();
    }

    /// Stores `records` as the last copy this node keeps of a relay it has no state installed of.
    pub(in crate::runtime) async fn store_records<'a>(
        &self,
        schema: &CompiledSchema,
        records: impl IntoIterator<Item = (Option<&'a str>, RuntimeRow)>,
    ) {
        self.route_records(schema);
        let records = records
            .into_iter()
            .map(|(branch, row)| MaterializedGenerationRecord {
                _identity: None,
                branch: branch.map(tenant),
                row,
                standing: Default::default(),
            })
            .collect::<Vec<_>>();
        let generation = MaterializedGeneration::new(1, 0, 1, schema.arrow_schema(), records);
        let sealed = generation
            .seal(
                self.runtime.inspection_executor(),
                &self.runtime.inner.snapshot_staging,
            )
            .await
            .assured("a handful of records seals");
        let store = self.runtime.inner.state_store.as_ref();
        store
            .assured("the test's runtime persists its state")
            .checkpoint_stream_writer()
            .publish_checkpoint_stream(
                &self.placement(RuntimeStateKind::MaterializedRelay, None),
                CheckpointMetadata {
                    lineage: CheckpointLineage::new(0),
                    lsm: sealed.descriptor.revision,
                    length: sealed.descriptor.length,
                    digest: sealed.descriptor.digest,
                },
                std::fs::File::open(sealed.artifact.path()).assured("the sealed copy is a file"),
                || Ok(()),
            )
            .assured("the test's store takes the copy");
    }

    /// Publishes `operation` as what the node's unit runs.
    pub(in crate::runtime) fn run(&self, operation: RelayProcessorOperationTemplate) {
        let processor = &self.node.identifier;
        let mut template = junction_branch_template(processor.as_str(), "events");
        let run = template
            .processors
            .get_mut(processor)
            .assured("the template holds the one processor it was built for");
        run.kind = self.node.kind;
        run.operation = operation;
        // A read takes the installed template alone. The source it was planned from is any.
        let source = ParametrizedProcessorNodeSpec {
            spec: ParametrizedProcessorSpec {
                kind: ModelKind::Junction,
                processor: processor.clone(),
                input_relays: vec![named("events")],
                input_collect_policies: HashMap::default(),
                mode: AckMode::Attached,
                from_where: HashMap::default(),
                filter_where: None,
                materialized_state: Vec::new(),
                operation: ParametrizedProcessorOperationSpec::Junction {
                    output_routes: ParametrizedProcessorOutputsSpec { routes: Vec::new() },
                },
            },
            branch_policy: None,
            binding: Default::default(),
        };
        let plan = StdArc::new(PublishedProcessorPlan {
            source: Arc::new(source),
            unit_revision: ProcessorUnitRevision::Stateless,
            template: StdArc::new(template),
        });
        let unit = NodeUnitRef::new(self.node.clone(), Unit::SINGLE);
        self.route(|routing| {
            routing.processor_plans.insert(unit, plan);
        });
    }

    /// The table of the processor's `section`.
    pub(in crate::runtime) fn section(&self, section: ProcessorStateSection) -> StateTableRef {
        StateTableRef::Processor {
            processor: self.node.clone(),
            section,
        }
    }

    /// The first page of `table`, with room and time for every row it has.
    pub(in crate::runtime) fn read<'a>(
        &'a self,
        table: &'a StateTableRef,
        layout: &StdArc<Schema>,
    ) -> StateTableRead<'a> {
        let ample = Instant::now()
            .checked_add(AMPLE)
            .assured("ten minutes from now is a representable instant");
        StateTableRead {
            domain: &self.domain,
            table,
            unit: Unit::SINGLE,
            placed: &self.placed,
            schema: SchemaFingerprint::from_digest(SCHEMA),
            layout: layout.clone(),
            partitioning: self.partitioning,
            copies: StateTableCopies::Held,
            names_every_branch: false,
            seek: StateTableSeek {
                fixed: Vec::new(),
                lower: Bound::Unbounded,
                upper: Bound::Unbounded,
            },
            after: None,
            until: None,
            condition: None,
            bounds: StateTablePageBounds {
                rows: NonZeroUsize::MAX,
                bytes: u64::MAX,
                reply: StateTableReply::Local,
            },
            deadline: ample,
        }
    }

    /// The branches `read` comes to in the node's branch table.
    pub(in crate::runtime) fn branches(&self, read: &StateTableRead<'_>) -> PageBranches {
        self.runtime
            .table_branches(read.read_unit(), read.placed)
            .and_then(|branches| branches.published(&self.runtime, read, &self.node))
            .assured("the fixture installed the node and its complete branch table")
    }

    /// Compiles `condition` over the branches of the node and the state columns `state`.
    pub(in crate::runtime) fn condition(
        &self,
        condition: &str,
        state: &[SchemaField],
    ) -> ProcessorStateTableFilter {
        self.keyed_condition(condition, state, None)
    }

    /// Compiles `condition` over the branches of the node, the state columns `state` and the `key`
    /// that the table's rows carry beside their state.
    pub(in crate::runtime) fn keyed_condition(
        &self,
        condition: &str,
        state: &[SchemaField],
        key: Option<StateTableKey<'_>>,
    ) -> ProcessorStateTableFilter {
        let mut branch = Vec::new();
        if self.partition.is_some() {
            branch.push(column("tenant", ParseAsType::String));
        }
        let scopes = StateTableScopes {
            parametrized: self.partition.is_some(),
            branch: &branch,
            state,
            key,
        };
        let filter = CompiledStateTableFilter::compile(&expression(condition), scopes, None)
            .assured("the test's condition reads columns of the table");
        ProcessorStateTableFilter {
            filter,
            partition: 0,
            now: Timestamp::from_unix_nanos(0),
        }
    }

    /// The page `read` asks for, as its owner answers it.
    pub(in crate::runtime) async fn page(
        &self,
        executor: &Executor,
        read: &StateTableRead<'_>,
    ) -> StateTablePage {
        self.runtime
            .read_state_table_page(executor, read, &ReadProgress::default())
            .await
            .assured("the fixture's owner answers a page")
    }

    /// The page `read` asks for, within a share of the bulk memory that begins with `initial` bytes
    /// and grows as an owner's does.
    pub(in crate::runtime) async fn page_within(
        &self,
        executor: &Executor,
        initial: u64,
        read: &StateTableRead<'_>,
    ) -> StateTablePage {
        executor
            .within_allowance(MemoryClass::Bulk, initial, |share| async move {
                self.runtime
                    .read_state_table_page(&share, read, &ReadProgress::default())
                    .await
            })
            .await
            .assured("a share within the class is granted")
            .assured("a page with room for its first row is read")
    }

    /// The page `read` asks for, and the bulk memory it holds.
    pub(in crate::runtime) async fn charged_page(
        &self,
        read: &StateTableRead<'_>,
    ) -> (StateTablePage, u64) {
        let executor = self.runtime.inspection_executor();
        let idle = executor.memory(MemoryClass::Bulk).reserved_bytes;
        let page = self.page(executor, read).await;
        let charged = executor
            .memory(MemoryClass::Bulk)
            .reserved_bytes
            .checked_sub(idle)
            .assured("the page holds what it was charged");
        (page, charged)
    }

    /// Reads the page `read` asks for as another node gets it, and encodes its reply while nothing
    /// is left of the bulk memory but what the page set aside. Tells how many rows it sent.
    pub(in crate::runtime) async fn rows_sent_alone(&self, mut read: StateTableRead<'_>) -> usize {
        let executor = self.runtime.inspection_executor();
        let reply = RemoteStateTableReply::new(u32::MAX, u32::MAX);
        read.bounds.reply = StateTableReply::Remote(reply);
        let page = self.page(executor, &read).await;
        let rows = page.batches.iter().map(RecordBatch::num_rows).sum();
        let _held = hold_all_but(executor, MemoryClass::Bulk, 0);
        let sent = timeout(
            PATIENCE,
            stream_state_table_page(executor, Ok(page), u64::MAX),
        )
        .await
        .assured("a page never waits for memory it set aside");
        assert!(sent.is_ok(), "the reply is encoded within its own memory");
        rows
    }

    /// Reads the table from `read` on, page after page as its owner answers them.
    pub(in crate::runtime) async fn pages(
        &self,
        executor: &Executor,
        read: StateTableRead<'_>,
    ) -> Vec<StateTablePage> {
        read_to_end(read, async |read| self.page(executor, read).await).await
    }

    /// The page `read` asks for, after which `read` asks for what follows it.
    pub(in crate::runtime) async fn next_page(
        &self,
        read: &mut StateTableRead<'_>,
    ) -> StateTablePage {
        let page = timeout(
            PATIENCE,
            self.page(self.runtime.inspection_executor(), read),
        )
        .await
        .assured("an idle node answers a page at once");
        let StateTableReach::Branch(reached) = &page.reached else {
            panic!("the page leaves rows behind it");
        };
        read.after = Some(reached.clone());
        page
    }

    /// Every page of the processor's `section`, each with at most `rows` rows.
    pub(in crate::runtime) async fn section_pages(
        &self,
        section: ProcessorStateSection,
        columns: &[SchemaField],
        rows: usize,
    ) -> Vec<StateTablePage> {
        let table = self.section(section);
        let mut read = self.read(&table, &layout(columns));
        read.bounds.rows = NonZeroUsize::new(rows).assured("a page takes at least one row");
        let executor = self.runtime.inspection_executor();
        timeout(PATIENCE, self.pages(executor, read))
            .await
            .assured("an idle node answers a read at once")
    }

    /// Why the node answers no page of the processor's `section`.
    pub(in crate::runtime) async fn section_refusal(
        &self,
        section: ProcessorStateSection,
        columns: &[SchemaField],
    ) -> Report<ProcessorStatePageError> {
        let table = self.section(section);
        self.refusal(&self.read(&table, &layout(columns))).await
    }

    /// Why the node refuses the page `read` asks for.
    pub(in crate::runtime) async fn refusal(
        &self,
        read: &StateTableRead<'_>,
    ) -> Report<ProcessorStatePageError> {
        let executor = self.runtime.inspection_executor();
        let progress = ReadProgress::default();
        let page = self
            .runtime
            .read_state_table_page(executor, read, &progress);
        timeout(PATIENCE, page)
            .await
            .assured("a refusal waits for nothing")
            .err()
            .assured("the test asks for a page the node cannot answer")
    }

    /// Counts what the processor's one unit keeps.
    pub(in crate::runtime) async fn count(
        &self,
    ) -> error_stack::Result<StateInspectionCounts, ProcessorStatePageError> {
        let unit = NodeUnitRef::new(self.node.clone(), Unit::SINGLE);
        let executor = self.runtime.inspection_executor();
        let count = self
            .runtime
            .count_processor_state(executor, &self.domain, &unit);
        timeout(PATIENCE, count)
            .await
            .assured("an idle node counts its state at once")
    }
}

/// The tenant of each row of `page`, whose rows stand in runs of one branch.
pub(in crate::runtime) fn row_tenants(page: &StateTablePage) -> Vec<String> {
    let mut tenants = Vec::new();
    for run in &page.runs {
        tenants.extend(std::iter::repeat_n(
            tenant_of(run.branch.as_ref()),
            run.rows,
        ));
    }
    tenants
}

/// Reads page after page, each from where the one before it came to, until one says that the table
/// ends with it.
pub(in crate::runtime) async fn read_to_end(
    mut read: StateTableRead<'_>,
    page: impl AsyncFn(&StateTableRead<'_>) -> StateTablePage,
) -> Vec<StateTablePage> {
    let mut pages = Vec::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        let answer = page(&read).await;
        let reached = answer.reached.clone();
        pages.push(answer);
        match reached {
            StateTableReach::End => return pages,
            StateTableReach::Branch(reached) => {
                assert_ne!(
                    read.after.as_ref(),
                    Some(&reached),
                    "a page comes further than the one before it"
                );
                read.after = Some(reached);
            }
        }
    }
}

/// The record `text`, which a relay with one text column ingested at `at`.
pub(in crate::runtime) fn text_record(text: impl Into<String>, at: i64) -> RuntimeRow {
    test_runtime_row([("payload".to_owned(), RuntimeValue::String(text.into()))])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(at))
}

/// The schema of [`text_record`]s.
pub(in crate::runtime) fn text_schema() -> Arc<CompiledSchema> {
    test_schema(&[("payload", ParseAsType::String)])
}

/// The columns of the table a relay of [`text_record`]s shows: its own, then the two it adds.
pub(in crate::runtime) fn text_columns() -> [SchemaField; 3] {
    [
        column("payload", ParseAsType::String),
        column("ingested_at_low_watermark", ParseAsType::Datetime),
        column("ingested_at_high_watermark", ParseAsType::Datetime),
    ]
}

/// The fields of a record with `fields` texts.
fn wide_fields(fields: usize) -> Vec<String> {
    let mut names = Vec::with_capacity(fields);
    for field in 0..fields {
        names.push(format!("text_{field:04}"));
    }
    names
}

/// The columns of the table a relay of records with `fields` texts shows: their own, then the two
/// it adds.
pub(in crate::runtime) fn wide_columns(fields: usize) -> Vec<SchemaField> {
    let [_, watermarks @ ..] = text_columns();
    let mut columns = Vec::new();
    for name in wide_fields(fields) {
        columns.push(column(&name, ParseAsType::String));
    }
    columns.extend(watermarks);
    columns
}

/// An installed state of a relay, with the right to change it.
pub(in crate::runtime) struct InstalledRecords {
    pub(in crate::runtime) state: MaterializedRelayStateOriginator,
    _assignment: MaterializedRelayStateAssignment,
}

/// A materialized relay whose one unit this node owns, with the state that keeps its records.
pub(in crate::runtime) struct RecordedRelay {
    pub(in crate::runtime) node: TableNode,
    pub(in crate::runtime) relay: RelayName,
    pub(in crate::runtime) table: StateTableRef,
    pub(in crate::runtime) records: InstalledRecords,
}

impl RecordedRelay {
    /// Installs the state of the relay `node`, whose records have `schema`, and routes its reads.
    pub(in crate::runtime) fn of(node: TableNode, schema: &CompiledSchema) -> Self {
        let records = node.install_records(schema, None);
        node.route_records(schema);
        let relay = RelayName::from(&node.node.identifier);
        Self {
            node,
            table: StateTableRef::Relay(relay.clone()),
            relay,
            records,
        }
    }

    /// A relay parametrized by `tenant` that keeps a text of `bytes` bytes for each of `tenants`.
    pub(in crate::runtime) async fn of_texts<'a>(
        runtime: Runtime,
        tenants: impl IntoIterator<Item = &'a str> + Clone,
        bytes: usize,
    ) -> Self {
        let node = TableNode::of_tenants(runtime, ModelKind::Relay, "events", tenants.clone());
        let mut relay = Self::of(node, &text_schema());
        for (at, tenant) in (1..).zip(tenants) {
            nervix_primitives::task::consume_budget().await;
            relay
                .record(Some(tenant), text_record("p".repeat(bytes), at))
                .await;
        }
        relay
    }

    /// A relay parametrized by `tenant` that keeps `fields` texts of `bytes` bytes for each of
    /// `tenants`.
    pub(in crate::runtime) async fn of_wide_records<'a>(
        runtime: Runtime,
        tenants: impl IntoIterator<Item = &'a str> + Clone,
        fields: usize,
        bytes: usize,
    ) -> Self {
        let names = wide_fields(fields);
        let texts = names
            .iter()
            .map(|name| (name.as_str(), ParseAsType::String));
        let schema = test_schema(&texts.collect::<Vec<_>>());
        let node = TableNode::of_tenants(runtime, ModelKind::Relay, "events", tenants.clone());
        let mut relay = Self::of(node, &schema);
        for (at, tenant) in (1..).zip(tenants) {
            nervix_primitives::task::consume_budget().await;
            let text = |name: &String| (name.clone(), RuntimeValue::String("p".repeat(bytes)));
            let row = test_runtime_row(names.iter().map(text))
                .with_ingested_at_watermarks(Timestamp::from_unix_nanos(at));
            relay.record(Some(tenant), row).await;
        }
        relay
    }

    /// Applies `row` as the record of `branch`, which it replaces when it was ingested later.
    pub(in crate::runtime) async fn record(&mut self, branch: Option<&str>, row: RuntimeRow) {
        let runtime = &self.node.runtime;
        runtime
            .apply_materialized_stream_records(&mut self.records.state, &branch.map(tenant), [row])
            .await
            .assured("this node owns the relay's state");
    }

    /// Removes the record of the branch `name`, as the end of the branch does.
    pub(in crate::runtime) fn forget(&mut self, name: &str) {
        let runtime = &self.node.runtime;
        runtime
            .delete_materialized_stream_key(&mut self.records.state, &Some(tenant(name)))
            .assured("this node owns the relay's state");
    }
}
