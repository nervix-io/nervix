//! A graph node of one test runtime, and the pages a test reads of its state tables.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** What a page read asks the runtime for beside the state itself: the node in the
//!   installed revision, the branch table of its partition, the plan its unit runs by, and a unit
//!   task that has restored.
//! - **Depends on.** The page reader, the runtime and its test fixtures.
//! - **Must not know.** What each kind of state keeps.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{ops::Bound, time::Duration};

use ahash::HashMap;
use arrow_schema::Schema;
use indexmap::IndexMap;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_interconnect::StateTableCopies;
use nervix_models::{
    AckMode, ClusterNodeName, DomainName, ModelKind, ModelName, NodeRef, NodeUnitRef, ParseAsType,
    PartitionEpochNumber, ProcessorStateSection, ResolvedParametrization, SchemaField,
    SchemaFingerprint, StateTableReach, StateTableRef, Timestamp, Unit,
};
use nervix_primitives::{
    sync::{Arc, StdArc, mpsc, watch},
    time::Instant,
};

use super::{
    ReadProgress, StateTablePage, StateTablePageBounds, StateTableRead, StateTableReply,
    StateTableSeek, keys::PageBranches,
};
use crate::{
    registry::{
        ExecutionNode, ParametrizedProcessorNodeSpec, ParametrizedProcessorOperationSpec,
        ParametrizedProcessorOutputsSpec, ParametrizedProcessorSpec,
    },
    runtime::{
        BranchKey, DomainRoutingSnapshot, HeldRowOrdering, ProcessorUnitRead,
        ProcessorUnitRevision, PublishedProcessorPlan, RelayProcessorOperationTemplate, Runtime,
        RuntimeStateKind, RuntimeStatePlacement, ScheduledNodeTask, UnitRestore, domain,
        expression, install_test_domain_revision, install_unpaced_test_domain,
        junction_branch_template, named,
        parametrizer_partition::TestBranchPartition,
        processor_branch_task::PROCESSOR_UNIT_READ_CAPACITY,
        processor_state_inspection::ProcessorStateTableFilter,
        publish_state_identity,
        state_table_filter::{CompiledStateTableFilter, StateTableScopes},
        string_branch_key, test_execution_revision, test_parametrization,
    },
};

/// How long a page has that is not to run out of time. No test waits for it to pass.
const AMPLE: Duration = Duration::from_secs(600);

/// The schema identity every test node is installed with.
const SCHEMA: [u8; 32] = [7; 32];

/// The key of the branch whose `tenant` is `name`, as a test partition lists it.
pub(in crate::runtime) fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).assured("one field forms a branch key")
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

/// A graph node that one test runtime runs as a single unit.
pub(in crate::runtime) struct TableNode {
    pub(in crate::runtime) runtime: Runtime,
    pub(in crate::runtime) domain: DomainName,
    pub(in crate::runtime) node: NodeRef,
    /// The branches of the node, or nothing for a node without branches.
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
        Self::install(
            runtime,
            kind,
            name,
            ResolvedParametrization::unparametrized(),
        )
    }

    /// Installs a node parametrized by `tenant`, whose partition lists `tenants`.
    pub(in crate::runtime) fn of_tenants<'a>(
        runtime: Runtime,
        kind: ModelKind,
        name: &str,
        tenants: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        let parametrization = test_parametrization(&[("tenant", ParseAsType::String)]);
        let mut node = Self::install(runtime, kind, name, parametrization);
        node.partition = Some(node.runtime.install_test_branch_partition(
            &node.domain,
            &named("test_branch"),
            Unit::SINGLE,
            ClusterNodeName::parse("node-1").assured("the fixture's node name is valid"),
            tenants.into_iter().map(|name| (tenant(name), 1)),
        ));
        node
    }

    fn install(
        runtime: Runtime,
        kind: ModelKind,
        name: &str,
        parametrization: ResolvedParametrization,
    ) -> Self {
        let domain = domain("inspected");
        let identifier = named::<ModelName>(name);
        let node = NodeRef::new(kind, identifier.clone());
        install_unpaced_test_domain(&runtime, &domain);
        publish_state_identity(&runtime, &domain, kind, identifier.clone());
        let mut revision = test_execution_revision(&domain, Vec::new());
        Arc::get_mut(&mut revision)
            .assured("the revision was built above and is not shared yet")
            .nodes
            .insert(
                node.clone(),
                ExecutionNode {
                    identifier,
                    identity: node.clone(),
                    resolved_parametrization: Some(parametrization),
                    schema_fingerprint: SchemaFingerprint::from_digest(SCHEMA),
                    inferencer_model: None,
                    units: IndexMap::new(),
                    materialized_relay: kind == ModelKind::Relay,
                    parametrizer: None,
                    ownership_state_components: Vec::new(),
                    gate_relays: Vec::new(),
                    executes_on_every_cluster_node: false,
                    partition_transition: None,
                },
            );
        install_test_domain_revision(
            &runtime,
            &domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        let (commands, _untaken) = mpsc::channel(1);
        let (unit_reads, reads) = mpsc::channel(PROCESSOR_UNIT_READ_CAPACITY);
        let (restore, restored) = watch::channel(UnitRestore::Finished);
        let (held_rows, _unwatched) = watch::channel(HeldRowOrdering::Continues);
        let unit = ScheduledNodeTask {
            commands,
            reads: unit_reads,
            restore: restored,
            held_rows,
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
            partition: None,
            restore,
            reads: Some(reads),
        }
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
            .state_placement_for_unit(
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
            schema: SchemaFingerprint::from_digest(SCHEMA),
            layout: layout.clone(),
            epoch: PartitionEpochNumber::FIRST,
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
                rows: usize::MAX,
                bytes: u64::MAX,
                reply: StateTableReply::Local,
            },
            deadline: ample,
            begins_by: ample,
        }
    }

    /// The branches `read` comes to in the node's branch table.
    pub(in crate::runtime) fn branches(&self, read: &StateTableRead<'_>) -> PageBranches {
        self.runtime
            .table_branches(read)
            .and_then(|branches| branches.published(&self.runtime, read, &self.node))
            .assured("the fixture installed the node and its complete branch table")
    }

    /// Compiles `condition` over the branches of the node and the state columns `state`.
    pub(in crate::runtime) fn condition(
        &self,
        condition: &str,
        state: &[SchemaField],
    ) -> ProcessorStateTableFilter {
        let mut branch = Vec::new();
        if self.partition.is_some() {
            branch.push(column("tenant", ParseAsType::String));
        }
        let scopes = StateTableScopes {
            parametrized: self.partition.is_some(),
            branch: &branch,
            state,
            ordering_key: &[],
        };
        let filter = CompiledStateTableFilter::compile(&expression(condition), scopes, None)
            .assured("the test's condition reads columns of the table");
        ProcessorStateTableFilter {
            filter,
            partition: 0,
            now: Timestamp::from_unix_nanos(0),
        }
    }

    /// Reads the table from `read` on, page after page as its owner answers them.
    pub(in crate::runtime) async fn pages(
        &self,
        executor: &Executor,
        read: StateTableRead<'_>,
    ) -> Vec<StateTablePage> {
        read_to_end(read, async |read| {
            self.runtime
                .read_state_table_page(executor, read, &ReadProgress::default())
                .await
                .assured("the fixture's owner answers a page")
        })
        .await
    }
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
        match reached.assured("a page with time to spare examines something") {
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
