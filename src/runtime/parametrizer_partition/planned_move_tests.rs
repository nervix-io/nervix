//! What the owner of a parametrizer partition may still decide once its registry was copied for a
//! planned move.
//!
//! Layer: test harness.
//! - **Owns.** The places, reports, claims and maintenance that reach an owner between that copy
//!   and the end of the move, whether the move is committed or given up, what a processor unit does
//!   while one of its batches waits for that end, also when the unit itself ends meanwhile or the
//!   owner's node leaves the cluster, and what a node knows of the next owner while the rest of the
//!   committed schedule waits or fails there, in the partition's domain or in another one. Also the
//!   claim of a key from a partition that moves, or that the claiming node does not know yet, what
//!   goes on while the next owner leaves such a claim unanswered, which nodes a waiting question can
//!   do without, and what a change that fails leaves of a partition it did not move.
//! - **Depends on.** The production hold, copy, installation and release of one node's runtime, a
//!   state store, a loopback cluster of one node, a second node that asks the first one or is
//!   asked by it, and the production loop of a processor unit on it.
//! - **Must not know.** How the leader of a move drives its steps on the other nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU16, NonZeroU64},
    pin::{Pin, pin},
    time::Duration,
};

use futures_util::{future::join, poll};
use nervix_execution::Executor;
use nervix_interconnect::{
    BranchActivitySource, BranchClaimRequest, BranchExchangeRefusal, BranchPlaceMode,
    BranchPublicationResponse, EntityGatePurpose, HandoffRelease, OwnershipHandoffSelection,
    PartitionTransitionAnswer, PartitionTransitionRequest, PartitionTransitionResponse,
    RequestError, Transport,
};
use nervix_models::{
    AckMode, ClusterNodeIncarnation, ClusterSchedule, CoordinationIdentity, CreateParametrizer,
    CreateSchema, DataPlaneSettings, DomainState, EntityGateTargets, Model, NodeSchedule,
    NodeUnitRef, OwnershipStateRecoveryOutcome, OwnershipTransition, ParametrizerPartitionEpoch,
    ParametrizerPartitions, ParseAsType, PartitionTransition, RelayName, ResolvedParametrization,
    ResolvedParametrizerPartitions, ScheduledDomain, SchemaField,
};
use nervix_primitives::{
    sync::{mpsc, oneshot},
    time::{sleep, timeout},
};
use nonzero_ext::nonzero;

use super::super::{
    tests::{at, tenant},
    *,
};
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_interconnect},
    registry::{EntitySwapExecution, OwnershipFingerprints, StateLeftBehind, SwapStopOrder},
    runtime::{
        BranchTemplate, DomainExecution, EntityGateLease, ProcessorRuntimeContext,
        ProcessorUnitRead, RelayBroadcast, RelayDispatchGate, RelayRecordBatch, RelayRuntimeFanIn,
        RuntimeEnvironment, RuntimeSettings, ScheduledNodeTask, ScheduledStateAssignment,
        decode_branch_lru_snapshot,
        handoff_releases::test_fixtures::{FollowedRun, ReleaseQuestions, serve_handoff_releases},
        partition_claims::{ReadCatalog, UnitPartitionTransition},
        processor_branch_task::{ProcessorNodeCommand, spawn_processor_node_runtime},
        processor_partition_moves::ClaimProgress,
        test_fixtures::{
            attach_loopback_cluster_over, connect_transports, domain, holder_start,
            junction_branch_template, named, nonzero_capacity, publish_unit_state_identity,
            scheduled_model, scheduled_statement, test_junction, test_schema, unpaced_domain_state,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckProgress, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

const WAIT: Duration = Duration::from_secs(30);

/// How `by_tenant` divides its keys into partitions.
#[derive(Clone, Copy)]
enum Partitions {
    /// One partition holds every key.
    One,
    /// Two partitions, before the parametrizer grows.
    Two,
    /// Four partitions, to which keys still move from the two the parametrizer had before.
    FourGrownFromTwo,
}

impl Partitions {
    fn count(self) -> NonZeroU16 {
        match self {
            Self::One => NonZeroU16::MIN,
            Self::Two => nonzero!(2u16),
            Self::FourGrownFromTwo => nonzero!(4u16),
        }
    }

    fn resolved(self) -> ResolvedParametrizerPartitions {
        ResolvedParametrizerPartitions::Direct(self.count())
    }

    /// The epoch a count change began, while its keys still move.
    fn epoch(self) -> Option<ParametrizerPartitionEpoch> {
        match self {
            Self::One | Self::Two => None,
            Self::FourGrownFromTwo => Some(ParametrizerPartitionEpoch {
                number: PartitionEpochNumber::FIRST.next(),
                partitions: self.resolved(),
                transition: Some(PartitionTransition {
                    previous: Self::Two.resolved(),
                }),
            }),
        }
    }

    /// The partition `key` belongs to.
    fn unit_of(self, key: &BranchKey) -> Unit {
        RelayPartitioning::of_partitions(self.resolved())
            .unit_of(&Some(key.clone()))
            .expect("a declared count places every key")
    }
}

/// A key that growing from two partitions to four moves.
struct MovedKey {
    key: BranchKey,
    /// The partition that holds the key until it is claimed.
    holder: Unit,
    /// The partition that takes the key over.
    claimant: Unit,
}

impl MovedKey {
    fn of_the_growth() -> Self {
        (0_u32..)
            .find_map(|index| {
                let key = tenant(&format!("tenant-{index}"));
                let holder = Partitions::Two.unit_of(&key);
                let claimant = Partitions::FourGrownFromTwo.unit_of(&key);
                (holder != claimant).then_some(Self {
                    key,
                    holder,
                    claimant,
                })
            })
            .expect("growing to four partitions moves some key")
    }

    /// Another key its holder has before the growth.
    fn another_of_the_holder(&self) -> BranchKey {
        (0_u32..)
            .map(|index| tenant(&format!("another-{index}")))
            .find(|key| Partitions::Two.unit_of(key) == self.holder)
            .expect("two partitions share the keys")
    }
}

/// One branch as a registry records it.
#[derive(Debug, PartialEq, Eq)]
struct RecordedBranch {
    key: String,
    incarnation: u64,
    last_activity: Timestamp,
}

impl RecordedBranch {
    fn of(entry: BranchSnapshotEntry<BranchKey>) -> Self {
        Self {
            key: entry.key.as_str().to_string(),
            incarnation: entry.incarnation,
            last_activity: entry.last_ingestion,
        }
    }
}

/// Everything a partition's registry records, in the order of its branches' last activity. The
/// owner a move ends at starts from exactly this.
#[derive(Debug, PartialEq, Eq)]
struct Registry {
    version: u64,
    branches: Vec<RecordedBranch>,
}

impl Registry {
    /// What the owner of `partition` on this node has decided so far.
    async fn of(partition: &TestBranchPartition) -> Self {
        let owner = partition.service.owner.lock().await;
        let owner = owner
            .as_ref()
            .expect("this node decides about the partition's branches");
        Self {
            version: owner.registry.version(),
            branches: owner
                .registry
                .snapshot_entries()
                .into_iter()
                .map(RecordedBranch::of)
                .collect(),
        }
    }

    /// What the owner of a partition starts from that takes `copy` over.
    fn copied_in(copy: &PersistedRuntimeStateEntry) -> Self {
        let mut branches = Vec::new();
        for entry in decode_branch_lru_snapshot(&copy.payload).expect("the copy decodes") {
            branches.push(RecordedBranch::of(BranchSnapshotEntry {
                key: entry.key.expect("a partition's branches have keys"),
                last_ingestion: entry.last_ingestion,
                incarnation: entry.incarnation,
            }));
        }
        Self {
            version: copy.lsm,
            branches,
        }
    }

    /// The branch of `key`, where the owner has one.
    fn branch_of(&self, key: &BranchKey) -> Option<&RecordedBranch> {
        self.branches
            .iter()
            .find(|branch| branch.key == key.as_str())
    }

    /// The incarnation of `key`'s branch, where the owner has one.
    fn incarnation_of(&self, key: &BranchKey) -> Option<u64> {
        Some(self.branch_of(key)?.incarnation)
    }

    fn names(&self, key: &BranchKey) -> bool {
        self.incarnation_of(key).is_some()
    }
}

/// What a schedule says about `by_tenant`, and what else its domain runs.
#[derive(Clone, Copy)]
struct Declaration {
    partitions: Partitions,
    max_branches: NonZeroU64,
    /// The mode of a junction that passes payments on, in a domain that has one.
    payments: Option<AckMode>,
}

impl Declaration {
    fn of(partitions: Partitions) -> Self {
        Self {
            partitions,
            max_branches: nonzero!(1024u64),
            payments: None,
        }
    }

    /// The schedule of `default` that places every partition on `node-1`, except `moved`, which the
    /// committed move gives to `node-2`.
    fn schedule(self, moved: Option<Unit>) -> ScheduledDomain {
        self.schedule_of(&domain("default"), moved)
    }

    /// The same schedule for the domain `scheduled`.
    fn schedule_of(self, scheduled: &DomainName, moved: Option<Unit>) -> ScheduledDomain {
        let key = CreateSchema {
            labels: Default::default(),
            name: named("tenant_key"),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        };
        let mut parametrizer = scheduled_model(Model::Parametrizer(CreateParametrizer {
            labels: Default::default(),
            name: named("by_tenant"),
            schema: named("tenant_key"),
            ttl: "5m".to_string(),
            partitions: ParametrizerPartitions::Direct(self.partitions.count()),
            max_branches: self.max_branches,
        }))
        .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
            named("by_tenant"),
            key.clone(),
            self.partitions.resolved(),
        )))
        .placed_on(Some(named("node-1")), vec![named("node-1")]);
        if let Some(moved) = moved {
            let unit = parametrizer
                .placement
                .units
                .get_mut(&moved)
                .expect("the parametrizer has the partition the move takes");
            unit.primary_node = Some(named("node-2"));
            unit.assigned_nodes = vec![named("node-2")];
            unit.ownership_transition = Some(OwnershipTransition {
                id: "planned-move".to_string(),
                source: named("node-1"),
                destination: named("node-2"),
                state_recovery: OwnershipStateRecoveryOutcome::Complete,
                resets: Vec::new(),
            });
        }
        let mut nodes = vec![scheduled_model(Model::Schema(key)), parametrizer];
        if let Some(mode) = self.payments {
            nodes.extend(payments_passed_on_in(mode));
        }
        let schedule = ScheduledDomain::new(scheduled.clone(), nodes, Vec::new());
        match self.partitions.epoch() {
            Some(epoch) => {
                schedule.with_partition_epochs(BTreeMap::from([(named("by_tenant"), epoch)]))
            }
            None => schedule,
        }
    }
}

/// A junction that passes payments on in `mode`, with its schema and its relays, on `node-1`.
fn payments_passed_on_in(mode: AckMode) -> Vec<NodeSchedule> {
    let mut junction = test_junction("pass_payments", "payments", "passed_payments");
    let Model::Junction(config) = junction.node.config.as_mut() else {
        panic!("the fixture schedules a junction");
    };
    config.mode = mode;
    vec![
        scheduled_statement("CREATE SCHEMA payment (amount I64)"),
        scheduled_statement("CREATE RELAY payments SCHEMA payment UNPARAMETRIZED"),
        scheduled_statement("CREATE RELAY passed_payments SCHEMA payment UNPARAMETRIZED"),
        junction,
    ]
}

/// The node `node-1`, which owns every partition of `by_tenant` in `default`, and a planned move of
/// one of them to `node-2`, which no test starts.
struct PlannedMove {
    runtime: Runtime,
    declaration: Declaration,
    /// The partition the move takes.
    moving: Unit,
    coordination: CoordinationIdentity,
    _directory: tempfile::TempDir,
}

impl PlannedMove {
    async fn of(declaration: Declaration, moving: Unit) -> Self {
        Self::with_settings(declaration, moving, settings()).await
    }

    async fn with_settings(
        declaration: Declaration,
        moving: Unit,
        settings: RuntimeSettings,
    ) -> Self {
        let transport = test_interconnect("test", &named("node-1")).await;
        Self::over(transport, declaration, moving, settings).await
    }

    async fn over(
        transport: Transport,
        declaration: Declaration,
        moving: Unit,
        settings: RuntimeSettings,
    ) -> Self {
        let directory = tempfile::tempdir().expect("the state directory opens");
        let database = fjall::Database::builder(directory.path())
            .open()
            .expect("the state database opens");
        let environment = RuntimeEnvironment {
            db: Some(database),
            ..RuntimeEnvironment::transient(Executor::default())
        };
        let runtime = Runtime::with_environment(environment, settings)
            .expect("the runtime opens its state store");
        transport.replace_live_nodes(&BTreeSet::from([named("node-1")]));
        attach_loopback_cluster_over(&runtime, &named("node-1"), transport).await;
        runtime.sync_domains(&BTreeMap::from([(
            domain("default"),
            unpaced_domain_state("default"),
        )]));
        let planned = Self {
            runtime,
            declaration,
            moving,
            coordination: CoordinationIdentity::new(named("node-1"), 11, 1),
            _directory: directory,
        };
        planned.install(declaration.schedule(None)).await;
        planned
    }

    /// Runs the node while `by_tenant` grows from two partitions to four and `moved` waits to be
    /// taken over. The key's branch is not the first one of its holder, so it has a number that no
    /// partition gives to its first branch.
    async fn during_the_growth(moved: &MovedKey, moving: Unit) -> Self {
        let transport = test_interconnect("test", &named("node-1")).await;
        Self::during_the_growth_over(transport, moved, moving).await
    }

    async fn during_the_growth_over(transport: Transport, moved: &MovedKey, moving: Unit) -> Self {
        let before = Declaration::of(Partitions::Two);
        let mut planned = Self::over(transport, before, moving, settings()).await;
        for key in [&moved.another_of_the_holder(), &moved.key] {
            planned
                .place(key, at(1))
                .await
                .expect("the owner places a key before the growth");
        }
        planned.declaration = Declaration::of(Partitions::FourGrownFromTwo);
        planned.install(planned.declaration.schedule(None)).await;
        planned
    }

    async fn install(&self, schedule: ScheduledDomain) {
        self.install_all([schedule]).await;
    }

    async fn install_all(&self, schedules: impl IntoIterator<Item = ScheduledDomain>) {
        self.runtime
            .apply_cluster_schedule(&named("node-1"), &ClusterSchedule::from_iter(schedules))
            .await
            .expect("the node installs the committed schedule");
    }

    /// Runs `another`, a domain of its own, on this node as well. Returns the committed domains.
    async fn run_beside(&self, another: ScheduledDomain) -> BTreeMap<DomainName, DomainState> {
        let mut domains = BTreeMap::new();
        for running in [&domain("default"), &another.schedule.domain] {
            domains.insert(running.clone(), unpaced_domain_state(running.as_str()));
        }
        self.runtime.sync_domains(&domains);
        self.install_all([another, self.declaration.schedule(None)])
            .await;
        domains
    }

    /// Runs `another` on this node, with two partitions of its own. The node changes it before
    /// `default`, because its name comes first. Returns the committed domains.
    async fn run_behind_another(&self) -> BTreeMap<DomainName, DomainState> {
        self.run_beside(Declaration::of(Partitions::Two).schedule_of(&domain("another"), None))
            .await
    }

    /// Commits the move together with a change of `another` that this node cannot make: that
    /// domain moves a partition as well, and no node is left for its second one.
    async fn commit_behind_a_change_that_fails(&self, domains: &BTreeMap<DomainName, DomainState>) {
        let mut unowned = Declaration::of(Partitions::Two)
            .schedule_of(&domain("another"), Some(Unit::partition(0)));
        let second = unowned
            .placement
            .of_mut(&self.entity())
            .and_then(|parametrizer| parametrizer.units.get_mut(&Unit::partition(1)))
            .expect("the other domain's parametrizer has two partitions");
        second.primary_node = None;
        second.assigned_nodes = Vec::new();
        let committed =
            ClusterSchedule::from_iter([unowned, self.declaration.schedule(Some(self.moving))]);
        let failed = self
            .runtime
            .apply_cluster_state(&named("node-1"), 2, domains, &BTreeMap::new(), &committed)
            .await
            .expect_err("the other domain has a partition without an owner");
        assert_eq!(
            format!("{failed:#}"),
            "failed to build domain execution for 'another': the scheduled parametrizer partition \
             is not available"
        );
    }

    /// Installs the partitions that `revision` moves, as a node does before anything else of a
    /// change.
    async fn install_moved(&self, revision: &ExecutionRevision) {
        self.runtime
            .install_moved_partitions(revision, &named("node-1"))
            .await
            .expect("the node installs the partition's next owner");
    }

    /// Begins to change the domain to `revision` and cannot: the change also replaces a junction,
    /// which the revision does not plan. The node then puts back what it changed by then.
    async fn fail_to_change(&self, revision: Arc<ExecutionRevision>) {
        let failing = EntitySwapExecution {
            entities: vec![NodeRef::new(
                ModelKind::Junction,
                named::<ModelName>("unplanned"),
            )],
            reassignments: Vec::new(),
            dynamic_updates: Vec::new(),
            state_purges: BTreeMap::new(),
            gate_relays: Vec::new(),
            forced_recovery_relays: Vec::new(),
            stop_order: SwapStopOrder::default(),
            state_left_behind: StateLeftBehind::default(),
        };
        let failed = self
            .runtime
            .swap_scheduled_nodes(&domain("default"), revision, &failing)
            .await
            .expect_err("the change replaces a junction that it does not plan");
        assert_eq!(
            format!("{failed:#}"),
            "failed to build domain execution for 'default': the desired execution revision has \
             no plan for junction 'unplanned'",
            "the change fails after the node installed its partitions"
        );
    }

    /// Takes the domain itself off this node, which keeps the domain's partitions: a node that
    /// builds a domain installs them first.
    fn take_the_domain_off(&self) -> DomainExecution {
        let (_, execution) = self
            .runtime
            .inner
            .executions
            .remove(&domain("default"))
            .expect("the node runs the domain");
        execution
    }

    fn entity(&self) -> NodeRef {
        NodeRef::new(ModelKind::Parametrizer, named::<ModelName>("by_tenant"))
    }

    /// The subject by which requests address the partition `unit`.
    fn subject(&self, unit: Unit) -> BranchPartitionSubject {
        BranchPartitionSubject {
            domain: domain("default"),
            parametrizer: named("by_tenant"),
            unit,
            epoch: match self.declaration.partitions.epoch() {
                Some(epoch) => epoch.number,
                None => PartitionEpochNumber::FIRST,
            },
        }
    }

    /// This node's service of the partition `unit`.
    fn partition(&self, unit: Unit) -> TestBranchPartition {
        TestBranchPartition {
            service: self
                .runtime
                .branch_partition_service(&self.subject(unit))
                .expect("this node has a service of every partition"),
        }
    }

    /// What this node publishes about the state of the partition the move takes: under which
    /// identity it is stored, and which nodes store it.
    fn state_assignment(&self) -> Option<StdArc<ScheduledStateAssignment>> {
        self.runtime
            .state_assignment_for_unit(&partition_key(&self.subject(self.moving)))
            .load_full()
    }

    /// What lets batches into the relay `payments` of `scheduled` on this node.
    fn payments_gate(&self, scheduled: &DomainName) -> Arc<RelayDispatchGate> {
        self.runtime
            .inner
            .executions
            .get(scheduled)
            .expect("the node runs the domain")
            .relay_services
            .get(&named::<RelayName>("payments"))
            .expect("the domain has the relay")
            .fanout
            .dispatch_gate()
    }

    /// Asks for a branch of `key`, as an entry point does with the first record of the key in hand.
    async fn place(
        &self,
        key: &BranchKey,
        accepted_at: Timestamp,
    ) -> error_stack::Result<u64, BranchOwnershipError> {
        place_from(&self.runtime, key, accepted_at).await
    }

    /// Answers `node-3`, which asks this node for a branch of `key`.
    async fn answer_another_node(
        &self,
        key: &BranchKey,
        accepted_at: Timestamp,
    ) -> Result<u64, RemoteOperationFailure> {
        let asking = named::<ClusterNodeName>("node-3");
        let answer = self
            .runtime
            .answer_branch_ownership(
                &asking,
                BranchOwnershipRequest::Place {
                    subject: self.subject(self.declaration.partitions.unit_of(key)),
                    key: BranchKey::to_remote_key(&Some(key.clone())),
                    source: asking.clone(),
                    request: 1,
                    mode: BranchPlaceMode::EvictBusy,
                    accepted_at,
                },
            )
            .await?;
        let BranchOwnershipAnswer::Placed { incarnation, .. } = answer else {
            panic!("a place is answered with the key's branch, not {answer:?}");
        };
        Ok(incarnation)
    }

    /// Reports a record of the branch `incarnation` of `key`, as an entry point does before it lets
    /// the record in.
    async fn report(
        &self,
        key: &BranchKey,
        incarnation: u64,
        accepted_at: Timestamp,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let domain = domain("default");
        let parametrizer = named("by_tenant");
        self.runtime
            .ask_partition_owner(
                || {
                    self.runtime.report_branch_activity(
                        &domain,
                        &parametrizer,
                        key,
                        incarnation,
                        BranchActivitySource::EntrypointInput,
                        accepted_at,
                    )
                },
                std::future::pending(),
            )
            .await
    }

    /// Asks the partition that holds `moved` to take `step`, as the partition that takes the key
    /// over does.
    async fn claim(
        &self,
        moved: &MovedKey,
        step: PartitionClaimStep,
    ) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
        self.runtime
            .answer_parametrizer_partition_claim(
                &PartitionClaimSubject {
                    domain: domain("default"),
                    entity: self.entity(),
                    epoch: self.subject(moved.holder).epoch,
                    holder: moved.holder,
                    claimant: moved.claimant,
                },
                Some(moved.key.clone()),
                step,
            )
            .await
    }

    /// A revision that lowers the branch limit of `by_tenant` to one and moves nothing.
    fn lowered_limit(&self) -> Arc<ExecutionRevision> {
        let lowered = Declaration {
            max_branches: NonZeroU64::MIN,
            ..self.declaration
        };
        ExecutionRevision::from_scheduled(&lowered.schedule(None))
            .expect("the lowered limit forms a complete revision")
    }

    /// Installs the revision that lowers the branch limit of `by_tenant` to one.
    async fn lower_the_limit(&self) {
        self.runtime
            .install_parametrizer_partitions(
                &domain("default"),
                &self.lowered_limit(),
                &named("node-1"),
            )
            .await
            .expect("the node installs the lowered limit");
    }

    /// Ends every service that a count change set aside, as the node does once the whole cluster
    /// runs a revision, and checks that it goes on running `partition` through the same service.
    async fn still_runs(&self, partition: &TestBranchPartition) {
        self.runtime
            .retire_previous_parametrizer_partitions(None)
            .await;
        let service = &partition.service;
        let subject = &service.subject;
        let installed = self
            .runtime
            .installed_service_of_epoch(subject)
            .expect("the node has a service of the partition");
        assert!(
            Arc::ptr_eq(&installed, service),
            "{subject:?} keeps its service"
        );
        assert!(
            service.maintenance.lock().is_some(),
            "{subject:?} goes on ending its idle branches and storing its registry"
        );
    }

    /// The unit the move takes.
    fn unit(&self) -> NodeUnitRef {
        NodeUnitRef::new(self.entity(), self.moving)
    }

    /// Holds the moving partition, as the leader of the move asks this node to first.
    async fn hold(&self) {
        let targets = EntityGateTargets::Units(vec![self.unit()]);
        self.runtime
            .engage_entity_gate_operation(
                &self.coordination,
                &domain("default"),
                &[],
                &targets,
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: Instant::now() + WAIT,
                    reason: "move a parametrizer partition",
                },
            )
            .await
            .expect("the node holds the partition for the move");
        assert!(
            self.runtime
                .entity_gate_operation_drain_status(
                    &self.coordination,
                    &domain("default"),
                    &[],
                    &targets,
                    EntityGatePurpose::OwnershipHandoff,
                )
                .expect("the node reports its hold")
                .is_drained(),
            "no relay feeds a parametrizer, so its hold has nothing to wait for"
        );
    }

    /// Holds the moving partition and copies its registry, as the leader of the move asks this node
    /// to. Returns what `node-2` will start from.
    async fn copy(&self) -> Registry {
        self.hold().await;
        let base = OwnershipFingerprints::of(&self.declaration.schedule(None))
            .expect("the installed schedule has ownership fingerprints")
            .base(&self.unit());
        self.runtime
            .capture_selected_ownership_handoff_state(
                &self.coordination,
                &domain("default"),
                &self.entity(),
                self.moving,
                base,
                OwnershipHandoffSelection::Unit,
            )
            .await
            .expect("the owner copies its registry for the move");
        let placement = self
            .runtime
            .owner_state_placement_for_unit(
                &domain("default"),
                RuntimeStateKind::BranchLru,
                ModelKind::Parametrizer,
                named::<ModelName>("by_tenant"),
                self.moving,
                None,
            )
            .expect("the installed schedule places the registry");
        let copied = self
            .runtime
            .stored_runtime_state_snapshot(&placement)
            .expect("the state store reads the copy")
            .expect("the copy is stored before the move takes it");
        Registry::copied_in(&copied)
    }

    /// Ends the hold without a new schedule, as the node does when the move cannot be committed.
    async fn give_up(&self) {
        self.runtime
            .release_entity_gate_operation(&self.coordination, &domain("default"))
            .await
            .expect("the node ends its hold");
    }

    /// Installs the schedule that gives the moving partition to `node-2` and then ends the hold, as
    /// the node does once the move is committed.
    async fn commit(&self) {
        self.install(self.declaration.schedule(Some(self.moving)))
            .await;
        self.give_up().await;
    }
}

/// Asks for a branch of `key` on the node of `runtime`, as an entry point that keeps running does
/// with the first record of the key in hand.
async fn place_from(
    runtime: &Runtime,
    key: &BranchKey,
    accepted_at: Timestamp,
) -> error_stack::Result<u64, BranchOwnershipError> {
    let domain = domain("default");
    let parametrizer = named("by_tenant");
    let request = runtime.next_branch_place_request();
    runtime
        .ask_partition_owner(
            || runtime.place_entrypoint_branch(&domain, &parametrizer, key, accepted_at, request),
            std::future::pending(),
        )
        .await
}

/// Whether `refused` came back because the question went to `node-2`. No test runs that node, and
/// the membership of the others does not list it, so what it is asked fails at once.
fn went_to_the_next_owner(refused: &Report<BranchOwnershipError>) -> bool {
    matches!(
        refused.downcast_ref::<RequestError>(),
        Some(RequestError::TargetLeft { node, .. }) if node == &named::<ClusterNodeName>("node-2")
    )
}

/// Whether `refused` came back because the partition that takes the key over asked `node-2` for it.
/// That partition says why it failed in words.
fn was_claimed_from_the_next_owner(refused: &Report<BranchOwnershipError>) -> bool {
    matches!(
        refused.current_context(),
        BranchOwnershipError::Refused(RemoteOperationFailure::Failed { reason, .. })
            if reason.contains("target node 'node-2' left the cluster")
    )
}

/// What an asker gets back while the partition that decides about its key rests on `node-3`. A
/// partition on `claimant` has to claim the key from that one, where there is one.
fn refused_by_the_owner_on_node_3(
    claimant: Option<ClusterNodeName>,
) -> Report<BranchOwnershipError> {
    let subject = RemoteOperationSubject::MovingUnit {
        domain: domain("default"),
        unit: NodeUnitRef::new(
            NodeRef::new(ModelKind::Parametrizer, named::<ModelName>("by_tenant")),
            Unit::partition(0),
        ),
        node: named("node-3"),
        claimant,
    };
    Report::new(BranchOwnershipError::Refused(
        RemoteOperationFailure::not_ready(subject),
    ))
}

/// Asks about a key on the node of `asking`, which hears `refusal` as long as the owner rests.
/// `change` ends the rest while the question number `refused` is on its way, too late for that one.
/// Whoever asks again after it is answered, so this returns only once the key did.
async fn ask_beside_a_change(
    asking: &Runtime,
    refused: u64,
    change: impl Fn(),
    refusal: impl Fn() -> Report<BranchOwnershipError>,
) {
    let asked = Cell::new(0_u64);
    let question = || async {
        let number = asked
            .get()
            .checked_add(1)
            .expect("a test asks a few questions");
        asked.set(number);
        if number > refused {
            return Ok(());
        }
        if number == refused {
            change();
        }
        Err(refusal())
    };
    timeout(
        WAIT,
        asking.ask_partition_owner(question, std::future::pending()),
    )
    .await
    .unwrap_or_else(|elapsed| panic!("the key waits on after question {refused}: {elapsed}"))
    .expect("whoever asks once the rest ended is answered");
}

/// `node-3`, which takes no part in the move. Its entry points ask `node-1` about every key.
struct AskingNode {
    runtime: Runtime,
    transport: Transport,
    /// How many of this node's questions about a key `node-1` refused.
    refused: watch::Receiver<u64>,
    /// What `node-1` was asked about the holds it released.
    questions: watch::Receiver<ReleaseQuestions>,
}

impl AskingNode {
    /// Runs `node-3` beside `planned`'s `node-1`, which answers it as its application does.
    async fn beside(
        planned: &PlannedMove,
        owner: &Transport,
        authority: &TestCertificateAuthority,
    ) -> Self {
        let deciding = planned.runtime.clone();
        let (refusals, refused) = watch::channel(0);
        owner
            .register_handler::<BranchOwnershipRequest, _, _>(move |context, request| {
                let deciding = deciding.clone();
                let refusals = refusals.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    let result = deciding.answer_branch_ownership(&peer, request).await;
                    if result.is_err() {
                        refusals.send_modify(|refused| *refused += 1);
                    }
                    BranchOwnershipResponse {
                        result: result.map_err(BranchExchangeRefusal::Operation),
                    }
                }
            })
            .expect("node-1 answers its partitions' askers once");
        let deciding = planned.runtime.clone();
        owner
            .register_handler::<BranchTablePageRequest, _, _>(move |_context, request| {
                let deciding = deciding.clone();
                async move {
                    let answer = deciding.answer_branch_table_page(&request);
                    BranchOwnershipResponse {
                        result: answer.map_err(BranchExchangeRefusal::Operation),
                    }
                }
            })
            .expect("node-1 serves its partitions' tables once");
        let run = ClusterNodeIncarnation::new(1);
        let questions = serve_handoff_releases(&planned.runtime, owner, run);

        let transport = authority.interconnect("test", &named("node-3")).await;
        let runtime = Runtime::with_environment(
            RuntimeEnvironment::transient(Executor::default()),
            settings(),
        )
        .expect("a runtime without a state store starts");
        attach_loopback_cluster_over(&runtime, &named("node-3"), transport.clone()).await;
        let following = runtime.clone();
        transport
            .register_handler::<BranchPublicationRequest, _, _>(move |context, request| {
                let following = following.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    let answer = following.answer_branch_publication(&peer, request).await;
                    BranchPublicationResponse {
                        result: answer.map_err(BranchExchangeRefusal::Operation),
                    }
                }
            })
            .expect("node-3 takes the news of its partitions' owners once");
        let members = BTreeSet::from([named("node-1"), named("node-3")]);
        owner.replace_live_nodes(&members);
        transport.replace_live_nodes(&members);
        connect_transports(owner, &transport);
        runtime.sync_domains(&BTreeMap::from([(
            domain("default"),
            unpaced_domain_state("default"),
        )]));
        let asking = Self {
            runtime,
            transport,
            refused,
            questions,
        };
        asking.install(planned.declaration.schedule(None)).await;
        asking
    }

    async fn install(&self, schedule: ScheduledDomain) {
        self.runtime
            .apply_cluster_schedule(&named("node-3"), &ClusterSchedule::from_iter([schedule]))
            .await
            .expect("the node installs the committed schedule");
    }

    /// Asks for a branch of `key`, as an entry point does with the first record of the key in hand.
    async fn place(
        &self,
        key: &BranchKey,
        accepted_at: Timestamp,
    ) -> error_stack::Result<u64, BranchOwnershipError> {
        place_from(&self.runtime, key, accepted_at).await
    }

    /// Resolves once `node-1` refused the keys of this node `count` times in all.
    async fn until_refused(&self, count: u64) {
        let mut refused = self.refused.clone();
        refused
            .wait_for(|refused| *refused == count)
            .await
            .expect("node-1 answers its partitions' askers for as long as the test runs");
    }

    /// Goes on with `placing`, which asks for a key of this node, until `node-1` refused the keys
    /// of this node `count` times in all.
    async fn keep_waiting(
        &self,
        placing: Pin<&mut impl Future<Output = error_stack::Result<u64, BranchOwnershipError>>>,
        count: u64,
    ) {
        timeout(WAIT, async {
            nervix_primitives::select! {
                placed = placing => panic!("the key was answered during the move: {placed:?}"),
                () = self.until_refused(count) => {}
            }
        })
        .await
        .expect("node-1 answers no key of a partition that moves");
    }

    /// Resolves once `node-1` refused a key of this node three times and holds the node's question
    /// about its releases. The key watched the schedule of its own node when it asked for the second
    /// time, and those releases as well when it asked for the third time. So from now on only the
    /// end of the move or another schedule can wake it.
    async fn until_waiting_for_a_release(&self) {
        self.until_refused(3).await;
        let mut questions = self.questions.clone();
        questions
            .wait_for(|seen| seen.asked == 2 && seen.open == 1)
            .await
            .expect("node-1 answers questions for as long as the test runs");
    }
}

/// `node-2` as the next owner of the partition that moves, which another partition asks for a key.
/// It answers once the test lets it.
struct NextOwner {
    /// Whether `node-2` was asked to release a key.
    asked: watch::Receiver<bool>,
    /// The branch `node-2` releases, once it may.
    released: watch::Sender<Option<ReleasedBranch>>,
    /// Kept so that the node's listener stays up for as long as the test runs.
    _transport: Transport,
}

impl NextOwner {
    /// Runs `node-2` beside the node of `claimant`, which reaches it.
    async fn beside(claimant: &Transport, authority: &TestCertificateAuthority) -> Self {
        let transport = authority.interconnect("test", &named("node-2")).await;
        let (asking, asked) = watch::channel(false);
        let (released, releasing) = watch::channel(None::<ReleasedBranch>);
        transport
            .register_handler::<BranchClaimRequest, _, _>(move |_context, request| {
                let asking = asking.clone();
                let mut releasing = releasing.clone();
                async move {
                    let BranchClaimRequest(request) = request;
                    let answer = match request {
                        PartitionTransitionRequest::Release { .. } => {
                            asking.send_replace(true);
                            let branch = releasing
                                .wait_for(Option::is_some)
                                .await
                                .expect("the test keeps node-2 for as long as it runs")
                                .clone()
                                .expect("the wait ends with a branch");
                            PartitionTransitionAnswer::Claim(PartitionClaimOutcome::Released {
                                key: ReleasedKey::Branch(branch),
                                start: holder_start(1),
                            })
                        }
                        PartitionTransitionRequest::Forget { .. } => {
                            PartitionTransitionAnswer::Forgotten
                        }
                        PartitionTransitionRequest::Locate { .. }
                        | PartitionTransitionRequest::CatalogShard { .. } => {
                            panic!("a declared count says which partition holds a key")
                        }
                    };
                    PartitionTransitionResponse { result: Ok(answer) }
                }
            })
            .expect("node-2 answers claims once");
        transport
            .register_handler::<BranchPublicationRequest, _, _>(|_context, news| async move {
                let version = match news {
                    BranchPublicationRequest::Publish(publication) => publication.version,
                    BranchPublicationRequest::ReplaceTable { version, .. } => version,
                };
                BranchPublicationResponse {
                    result: Ok(HeldBranchTable {
                        version: Some(version),
                    }),
                }
            })
            .expect("node-2 takes the news of its partitions' owners once");
        claimant.replace_live_nodes(&BTreeSet::from([named("node-1"), named("node-2")]));
        connect_transports(claimant, &transport);
        Self {
            asked,
            released,
            _transport: transport,
        }
    }

    /// Goes on with `placing` until its partition asks `node-2` for the key.
    async fn until_asked(
        &self,
        placing: Pin<&mut impl Future<Output = error_stack::Result<u64, BranchOwnershipError>>>,
    ) {
        let mut asked = self.asked.clone();
        timeout(WAIT, async {
            nervix_primitives::select! {
                placed = placing => panic!("node-2 has not released the key yet: {placed:?}"),
                asked = asked.wait_for(|asked| *asked) => {
                    asked.expect("node-2 answers claims for as long as the test runs");
                }
            }
        })
        .await
        .expect("the partition asks node-2 for the key");
    }

    /// Lets `node-2` release the key whose `branch` it took over with the partition.
    fn release(&self, branch: &RecordedBranch) {
        self.released.send_replace(Some(ReleasedBranch {
            incarnation: branch.incarnation,
            last_activity: branch.last_activity,
            checkpoints: Vec::new(),
        }));
    }
}

/// The wait of `node-1` for a key of a partition on `node-2`. That partition has to claim the key
/// from one that rests on `node-3`. `node-2` reaches both others, and they cannot reach each other.
struct KeyBetweenThreeNodes {
    claiming: FollowedRun,
    resting: FollowedRun,
    wait: PartitionMoveWait,
}

impl KeyBetweenThreeNodes {
    async fn start() -> Self {
        let authority = TestCertificateAuthority::generate();
        let transport = authority.interconnect("test", &named("node-1")).await;
        let asking = Runtime::default();
        attach_loopback_cluster_over(&asking, &named("node-1"), transport.clone()).await;
        let run = ClusterNodeIncarnation::new(1);
        let claiming = FollowedRun::start(&authority, &transport, "node-2", run).await;
        let resting = FollowedRun::start(&authority, &claiming.transport, "node-3", run).await;

        let mut wait = timeout(WAIT, async {
            let mut watched = None;
            loop {
                nervix_primitives::task::consume_budget().await;
                let refusal = refused_by_the_owner_on_node_3(Some(named("node-2")));
                match asking.partition_move(watched, refusal).await {
                    Ok(PartitionMove::Found(found)) => watched = found,
                    Ok(PartitionMove::Underway(wait)) => return wait,
                    Err(refusal) => panic!("node-1 can follow both nodes: {refusal:#}"),
                }
            }
        })
        .await
        .expect("node-1 follows both nodes though it reaches only node-2");
        // Each count was answered once at once and is asked for again. `node-2` holds both of those
        // questions, and one of its own to `node-3`, so nothing else that a node does ends the wait.
        claiming.until_asked(4, 2).await;
        resting.until_open(1).await;
        assert!(
            poll!(pin!(wait.ended())).is_pending(),
            "neither node did anything yet"
        );
        Self {
            claiming,
            resting,
            wait,
        }
    }
}

/// A key that a partition on `node-1` can only claim from `node-2`, which has yet to answer.
/// `node-1` knows `node-2` as the next owner of the partition that held the key, and has made
/// nothing else of the committed change.
struct UnansweredClaim {
    planned: PlannedMove,
    moved: MovedKey,
    /// The partition that takes the key over.
    claimant: TestBranchPartition,
    next_owner: NextOwner,
    /// What `node-2` started from, the key's branch included.
    copied: Registry,
}

impl UnansweredClaim {
    async fn prepare() -> Self {
        let authority = TestCertificateAuthority::generate();
        let transport = authority.interconnect("test", &named("node-1")).await;
        let moved = MovedKey::of_the_growth();
        let planned =
            PlannedMove::during_the_growth_over(transport.clone(), &moved, moved.holder).await;
        let claimant = planned.partition(moved.claimant);
        let next_owner = NextOwner::beside(&transport, &authority).await;
        let copied = planned.copy().await;
        let claim = Self {
            planned,
            moved,
            claimant,
            next_owner,
            copied,
        };
        claim.planned.install_moved(&claim.committed()).await;
        claim
    }

    /// What the move commits.
    fn committed(&self) -> Arc<ExecutionRevision> {
        let schedule = self.planned.declaration.schedule(Some(self.planned.moving));
        ExecutionRevision::from_scheduled(&schedule)
            .expect("the committed schedule forms a complete revision")
    }

    /// Lets `node-2` answer the claim of `placing` at last. The claim ends in the owner that began
    /// it, and the key keeps its branch.
    async fn ends_where_it_began(
        &self,
        placing: Pin<&mut impl Future<Output = error_stack::Result<u64, BranchOwnershipError>>>,
    ) {
        assert!(
            !Registry::of(&self.claimant).await.names(&self.moved.key),
            "node-2 has not released the key yet"
        );
        let held = self
            .copied
            .branch_of(&self.moved.key)
            .expect("the partition moved with the key it holds");
        self.next_owner.release(held);
        let claimed = timeout(WAIT, placing)
            .await
            .expect("node-2 answers the claim")
            .expect("the partition takes the key over");
        assert_eq!(claimed, held.incarnation, "a claimed key keeps its branch");
        assert!(
            Registry::of(&self.claimant).await.names(&self.moved.key),
            "the claim ends in the owner that began it"
        );
    }
}

/// The running unit of a junction that `by_tenant` parametrizes, a part of the domain its node runs.
/// It reports every batch it takes to the partition of the batch's key.
struct ReportingUnit {
    runtime: Runtime,
    unit: NodeUnitRef,
    input: RelayBroadcast<RelayRecordBatch>,
    commands: mpsc::Sender<ProcessorNodeCommand>,
    reads: mpsc::Sender<ProcessorUnitRead>,
}

impl ReportingUnit {
    /// The junction as the one unit it is without several partitions.
    fn start(runtime: &Runtime) -> Self {
        Self::start_as(runtime, Unit::SINGLE, None)
    }

    /// The unit of the junction that takes `moved` over while `by_tenant` grows. It keeps the key's
    /// first batch back until it knows whether the key's former unit still has a branch of it.
    fn start_during_the_growth(runtime: &Runtime, moved: &MovedKey) -> Self {
        let transition = UnitPartitionTransition {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: RelayPartitioning::of_partitions(Partitions::FourGrownFromTwo.resolved()),
            previous: RelayPartitioning::of_partitions(Partitions::Two.resolved()),
            holding: BTreeSet::new(),
            unit: moved.claimant,
        };
        Self::start_as(runtime, moved.claimant, Some(transition))
    }

    fn start_as(
        runtime: &Runtime,
        unit: Unit,
        partition_transition: Option<UnitPartitionTransition>,
    ) -> Self {
        let junction = junction_branch_template("route_orders", "orders");
        let node = junction.owner.node.clone();
        publish_unit_state_identity(
            runtime,
            DomainNodeUnitRef::new(
                DomainNodeRef::node_in(domain("default"), node.kind, node.identifier.clone()),
                unit,
            ),
        );
        let template = BranchTemplate {
            owner: NodeUnitRef::new(node, unit),
            parametrizer: Some(named("by_tenant")),
            partition_transition,
            ..junction
        };
        let unit = template.owner.clone();
        let input = RelayBroadcast::with_capacity(nonzero_capacity(1));
        let mut execution = runtime
            .inner
            .executions
            .get_mut(&domain("default"))
            .expect("the node runs the domain");
        let task = spawn_processor_node_runtime(
            ProcessorRuntimeContext::new(runtime.clone(), domain("default")),
            &execution.shutdown,
            template,
            vec![(
                named("orders"),
                RelayRuntimeFanIn::new(input.new_receiver()),
            )],
            Duration::from_secs(3_600),
        );
        let commands = task.commands.clone();
        let reads = task.reads.clone();
        execution.node_tasks.insert(unit.clone(), task);
        drop(execution);
        Self {
            runtime: runtime.clone(),
            unit,
            input,
            commands,
            reads,
        }
    }

    /// Resolves once the unit keeps a batch back whose key may have a branch in another unit.
    async fn until_it_looks_for_a_key(&self) {
        let looks_for_one = || {
            self.runtime
                .partition_transition_holdings(
                    &domain("default"),
                    &named("by_tenant"),
                    PartitionEpochNumber::FIRST.next(),
                )
                .iter()
                .any(|unit| unit.counts.waiting == 1)
        };
        timeout(WAIT, async {
            while !looks_for_one() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the unit publishes that a key waits");
    }

    /// Tells the unit that no other unit has a branch of any key, as its own search does. That
    /// search finds nobody to ask here, because no schedule names the junction.
    async fn finds_no_key_elsewhere(&self) {
        self.commands
            .send(ProcessorNodeCommand::PartitionClaim(
                ClaimProgress::CatalogRead(Ok(ReadCatalog::default())),
            ))
            .await
            .expect("the unit takes what its search found");
    }

    /// Takes the unit out of its domain, as the change that ends it does first.
    fn leave_its_domain(&self) -> ScheduledNodeTask {
        self.runtime
            .inner
            .executions
            .get_mut(&domain("default"))
            .expect("the node runs the domain")
            .node_tasks
            .remove(&self.unit)
            .expect("the unit is a part of the domain until it ends")
    }

    /// Hands the unit a batch of one record of `key`. Returns what the record's source is told.
    async fn hand(&self, key: &BranchKey) -> AckCompletion {
        let (acks, told) = AckSet::root();
        let batch = RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            Some(key.clone()),
            test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
            acks,
        )
        .expect("one record forms a batch");
        self.input
            .broadcast(batch)
            .await
            .expect("the unit reads its relay");
        told
    }

    /// The keys of the unit's branches, as an inspection reads them.
    async fn branches(&self) -> Vec<Option<BranchKey>> {
        let (response, answer) = oneshot::channel();
        self.reads
            .send(ProcessorUnitRead::ListStateBranches { response })
            .await
            .expect("the unit takes reads");
        let running = timeout(WAIT, answer)
            .await
            .expect("the unit answers a read")
            .expect("the unit keeps the read until it answers it")
            .expect("a unit without stored state has nothing to restore first");
        let mut keys = Vec::with_capacity(running.len());
        for branch in running {
            keys.push(branch.key);
        }
        keys
    }

    /// Stops the domain on this node, which waits for the unit to end.
    async fn stop(&self) {
        timeout(
            WAIT,
            self.runtime
                .abort_domain_execution_start(&domain("default")),
        )
        .await
        .expect("the domain's stop ends the unit");
    }
}

/// A processor unit on `node-3` that holds a batch for a partition whose owner rests, with another
/// batch of the same key behind it.
struct WaitingUnit {
    planned: PlannedMove,
    /// The owner that rests, on `node-1`.
    resting: TestBranchPartition,
    /// What the partition's next owner starts from.
    copied: Registry,
    asking: AskingNode,
    unit: ReportingUnit,
    waiting: AckCompletion,
    behind_it: AckCompletion,
}

impl WaitingUnit {
    async fn start() -> Self {
        let authority = TestCertificateAuthority::generate();
        let transport = authority.interconnect("test", &named("node-1")).await;
        let planned = PlannedMove::over(
            transport.clone(),
            Declaration::of(Partitions::One),
            Unit::SINGLE,
            settings(),
        )
        .await;
        let resting = planned.partition(planned.moving);
        let asking = AskingNode::beside(&planned, &transport, &authority).await;
        let acme = tenant("acme");
        asking
            .place(&acme, at(1))
            .await
            .expect("the owner places a key before the move");
        let unit = ReportingUnit::start(&asking.runtime);
        let copied = planned.copy().await;

        let waiting = unit.hand(&acme).await;
        timeout(WAIT, asking.until_waiting_for_a_release())
            .await
            .expect("the unit's node follows the releases of the node whose owner rests");
        // The unit answers no read while it asks the owner, so its answer says that it has set the
        // batch aside.
        assert!(
            unit.branches().await.is_empty(),
            "the unit has no branch before its first batch passes"
        );
        let behind_it = unit.hand(&acme).await;
        Self {
            planned,
            resting,
            copied,
            asking,
            unit,
            waiting,
            behind_it,
        }
    }

    /// Checks that no batch was refused, and that the owner that rested recorded neither.
    async fn assert_both_batches_passed(self) {
        for told in [self.waiting, self.behind_it] {
            nervix_primitives::task::consume_budget().await;
            assert_eq!(
                told_in_the_end(told).await,
                AckOutcome::Ack,
                "a unit that ends refuses no batch it holds"
            );
        }
        assert_eq!(
            Registry::of(&self.resting).await,
            self.copied,
            "the owner records no activity once its registry was copied for a move"
        );
    }
}

/// What the source of a batch is told in the end.
async fn told_in_the_end(mut told: AckCompletion) -> AckOutcome {
    timeout(WAIT, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let AckProgress::Complete(outcome) = told.wait_for_progress().await {
                return outcome;
            }
        }
    })
    .await
    .expect("the batch is answered")
}

/// Settings under which no maintenance pass falls due while a test runs.
fn settings() -> RuntimeSettings {
    settings_scanning_every(Duration::from_secs(3_600))
}

/// Settings under which a partition looks for expired branches every `scan`.
fn settings_scanning_every(scan: Duration) -> RuntimeSettings {
    let mut settings = RuntimeSettings::resolve(Some(Duration::from_secs(3_600)), None)
        .expect("the runtime settings declare no validation");
    settings.data_plane = DataPlaneSettings::resolve(nervix_models::DataPlaneSettingOverrides {
        branch_expiration_scan: Some(scan),
        ..Default::default()
    })
    .expect("a positive scan interval is a valid setting");
    settings
}

/// A move that is given up leaves the owner as it was. A key that first appeared after the copy
/// waits until then, and its branch begins at the owner that stays.
#[nervix_primitives::test]
async fn a_new_key_waits_for_a_move_and_begins_at_the_owner_that_stays() {
    let planned = PlannedMove::of(Declaration::of(Partitions::One), Unit::SINGLE).await;
    let partition = planned.partition(planned.moving);
    planned
        .place(&tenant("warm"), at(1))
        .await
        .expect("the owner places a key before the move");
    let copied = planned.copy().await;

    let acme = tenant("acme");
    let mut placing = pin!(planned.place(&acme, at(2)));
    let answered = poll!(placing.as_mut());
    assert_eq!(
        Registry::of(&partition).await,
        copied,
        "the owner decides about no key once its registry was copied for a move"
    );
    assert!(answered.is_pending(), "the key waits until the move ends");

    planned.give_up().await;
    let incarnation = timeout(WAIT, placing)
        .await
        .expect("the end of the move wakes the waiting key")
        .expect("the owner that stays places the key");
    let decided = Registry::of(&partition).await;
    assert!(decided.names(&tenant("warm")) && decided.names(&acme));
    assert_eq!(
        planned
            .runtime
            .entrypoint_branch_incarnation(&domain("default"), &named("by_tenant"), &acme)
            .expect("this node follows the partition's table"),
        Some(incarnation)
    );
}

/// The owner a committed move replaced never decides about a key that first appeared after its
/// copy: the key asks the partition's next owner instead, which no test here starts.
#[nervix_primitives::test]
async fn a_new_key_asks_the_next_owner_once_a_move_is_committed() {
    let planned = PlannedMove::of(Declaration::of(Partitions::One), Unit::SINGLE).await;
    let replaced = planned.partition(planned.moving);
    planned
        .place(&tenant("warm"), at(1))
        .await
        .expect("the owner places a key before the move");
    let copied = planned.copy().await;

    let acme = tenant("acme");
    let mut placing = pin!(planned.place(&acme, at(2)));
    let answered = poll!(placing.as_mut());
    assert_eq!(
        Registry::of(&replaced).await,
        copied,
        "the owner decides about no key once its registry was copied for a move"
    );
    assert!(answered.is_pending(), "the key waits until the move ends");

    planned.commit().await;
    let refused = timeout(WAIT, placing)
        .await
        .expect("the installed schedule wakes the waiting key")
        .expect_err("node-2 does not run in this test");
    assert!(
        went_to_the_next_owner(&refused),
        "the key asks node-2, which cannot answer: {refused:#}"
    );
    assert_eq!(Registry::of(&replaced).await, copied);
}

/// A move that is given up changes no schedule, and only the nodes that take part in it hear of its
/// end. A key that first appears on another node learns of it from the node whose owner rests.
#[nervix_primitives::test]
async fn a_new_key_on_a_node_outside_the_move_waits_until_the_move_is_given_up() {
    let authority = TestCertificateAuthority::generate();
    let transport = authority.interconnect("test", &named("node-1")).await;
    let planned = PlannedMove::over(
        transport.clone(),
        Declaration::of(Partitions::One),
        Unit::SINGLE,
        settings(),
    )
    .await;
    let partition = planned.partition(planned.moving);
    let asking = AskingNode::beside(&planned, &transport, &authority).await;
    let copied = planned.copy().await;

    let acme = tenant("acme");
    let mut placing = pin!(asking.place(&acme, at(2)));
    timeout(WAIT, async {
        nervix_primitives::select! {
            placed = placing.as_mut() => panic!("the key was answered during the move: {placed:?}"),
            () = asking.until_waiting_for_a_release() => {}
        }
    })
    .await
    .expect("the key's node follows the releases of the node whose owner rests");
    assert_eq!(
        Registry::of(&partition).await,
        copied,
        "the owner decides about no key once its registry was copied for a move"
    );

    planned.give_up().await;
    let incarnation = timeout(WAIT, placing)
        .await
        .expect("the end of the move wakes the waiting key")
        .expect("the owner that stays places the key");
    assert!(Registry::of(&partition).await.names(&acme));
    assert_eq!(
        asking
            .runtime
            .entrypoint_branch_incarnation(&domain("default"), &named("by_tenant"), &acme)
            .expect("node-3 follows the partition's table"),
        Some(incarnation)
    );
}

/// The node an owner leaves can install the committed schedule late. A key on a node that has it
/// already asks the partition's next owner without waiting for that.
#[nervix_primitives::test]
async fn a_new_key_asks_the_next_owner_once_its_own_node_knows_it() {
    let authority = TestCertificateAuthority::generate();
    let transport = authority.interconnect("test", &named("node-1")).await;
    let planned = PlannedMove::over(
        transport.clone(),
        Declaration::of(Partitions::One),
        Unit::SINGLE,
        settings(),
    )
    .await;
    let replaced = planned.partition(planned.moving);
    let asking = AskingNode::beside(&planned, &transport, &authority).await;
    let copied = planned.copy().await;

    let acme = tenant("acme");
    let mut placing = pin!(asking.place(&acme, at(2)));
    timeout(WAIT, async {
        nervix_primitives::select! {
            placed = placing.as_mut() => panic!("the key was answered during the move: {placed:?}"),
            () = asking.until_waiting_for_a_release() => {}
        }
    })
    .await
    .expect("the key's node follows the releases of the node whose owner rests");

    asking
        .install(planned.declaration.schedule(Some(planned.moving)))
        .await;
    let refused = timeout(WAIT, placing)
        .await
        .expect("the schedule installed on the key's node wakes it")
        .expect_err("node-2 does not run in this test");
    assert!(
        went_to_the_next_owner(&refused),
        "the key asks node-2, which cannot answer: {refused:#}"
    );
    assert_eq!(
        Registry::of(&replaced).await,
        copied,
        "the owner decides about no key once its registry was copied for a move"
    );
}

/// The next owner counts a branch's idle time from the activity in the copy. A record of a known
/// key waits with its report, so no owner forgets that activity.
#[nervix_primitives::test]
async fn a_record_of_a_known_key_waits_with_its_report_while_its_partition_moves() {
    let planned = PlannedMove::of(Declaration::of(Partitions::One), Unit::SINGLE).await;
    let partition = planned.partition(planned.moving);
    let warm = tenant("warm");
    let incarnation = planned
        .place(&warm, at(1))
        .await
        .expect("the owner places a key before the move");
    let copied = planned.copy().await;

    let mut reporting = pin!(planned.report(&warm, incarnation, at(2)));
    let answered = poll!(reporting.as_mut());
    assert_eq!(
        Registry::of(&partition).await,
        copied,
        "the owner records no activity once its registry was copied for a move"
    );
    assert!(
        answered.is_pending(),
        "the record waits until the move ends"
    );

    planned.give_up().await;
    timeout(WAIT, reporting)
        .await
        .expect("the end of the move wakes the waiting record")
        .expect("the owner that stays records the activity");
    assert_eq!(
        Registry::of(&partition).await.branches,
        [RecordedBranch {
            key: warm.as_str().to_string(),
            incarnation,
            last_activity: at(2),
        }]
    );
}

/// A processor unit reports each batch to the partition of the batch's key before a branch takes
/// it. The batch waits for as long as the partition's owner rests, and the unit goes on answering
/// reads beside it. Nothing refuses the batch, and its branch takes it once the move is given up.
#[nervix_primitives::test]
async fn a_processor_unit_answers_reads_while_its_batch_waits_for_a_moving_partition() {
    let authority = TestCertificateAuthority::generate();
    let transport = authority.interconnect("test", &named("node-1")).await;
    let planned = PlannedMove::over(
        transport.clone(),
        Declaration::of(Partitions::One),
        Unit::SINGLE,
        settings(),
    )
    .await;
    let partition = planned.partition(planned.moving);
    let asking = AskingNode::beside(&planned, &transport, &authority).await;
    let acme = tenant("acme");
    asking
        .place(&acme, at(1))
        .await
        .expect("the owner places a key before the move");
    let unit = ReportingUnit::start(&asking.runtime);
    let copied = planned.copy().await;

    let mut told = unit.hand(&acme).await;
    timeout(WAIT, asking.until_waiting_for_a_release())
        .await
        .expect("the unit's node follows the releases of the node whose owner rests");
    let named_meanwhile = unit.branches().await;
    assert!(
        named_meanwhile.is_empty(),
        "the unit answers while its first batch waits, and has no branch yet: {named_meanwhile:?}"
    );
    let settled = poll!(pin!(told.wait_for_progress()));
    assert!(
        settled.is_pending(),
        "the batch's source is told nothing while the batch waits, not {settled:?}"
    );
    assert_eq!(
        Registry::of(&partition).await,
        copied,
        "the owner records no activity once its registry was copied for a move"
    );

    planned.give_up().await;
    assert_eq!(
        told_in_the_end(told).await,
        AckOutcome::Ack,
        "the end of the move wakes the batch, and it passes the unit"
    );
    assert_eq!(unit.branches().await, [Some(acme.clone())]);
    let recorded = Registry::of(&partition).await;
    assert!(
        recorded.names(&acme) && recorded.branches != copied.branches,
        "the owner that stays records the batch's activity: {recorded:?}"
    );
    unit.stop().await;
}

/// A node that stops installs no schedule any more, so the end of a move may never reach a batch
/// that waits there. The unit that holds the batch ends all the same, and with it every batch.
#[nervix_primitives::test]
async fn a_unit_ends_with_its_domain_while_its_batch_waits_for_a_moving_partition() {
    let waiting = WaitingUnit::start().await;
    waiting.unit.stop().await;
    waiting.assert_both_batches_passed().await;
}

/// A committed move replaces the owner a unit asks, and only the schedule names the next one. A
/// node that stops before it installs that schedule never learns of it.
#[nervix_primitives::test]
async fn a_unit_ends_with_its_domain_though_its_node_never_learns_of_the_next_owner() {
    let waiting = WaitingUnit::start().await;
    waiting.planned.commit().await;
    let mut refused = waiting.asking.refused.clone();
    timeout(WAIT, refused.wait_for(|refused| *refused > 3))
        .await
        .expect("the end of the move wakes the batch, and the owner it replaced refuses it")
        .expect("node-1 answers its partitions' askers for as long as the test runs");
    waiting.unit.stop().await;
    waiting.assert_both_batches_passed().await;
}

/// The drop of a processor waits until the unit has ended. The drop can be on its way when a move
/// copies the partition, and the node installs the move only after it.
#[nervix_primitives::test]
async fn a_dropped_unit_ends_while_its_batch_waits_for_a_moving_partition() {
    let waiting = WaitingUnit::start().await;
    timeout(WAIT, waiting.unit.leave_its_domain().discard())
        .await
        .expect("the drop waits for no move")
        .expect("the unit answers the drop");
    waiting.assert_both_batches_passed().await;
}

/// A change of a processor hands its branches to the unit's next task. The change can be on its way
/// when a move copies the partition, and the node installs the move only after it.
#[nervix_primitives::test]
async fn a_unit_hands_over_while_its_batch_waits_for_a_moving_partition() {
    let waiting = WaitingUnit::start().await;
    let handed_over = timeout(WAIT, waiting.unit.leave_its_domain().handoff())
        .await
        .expect("the handover waits for no move")
        .expect("the unit answers the handover");
    assert_eq!(handed_over.len(), 1, "the branch of the batches goes on");
    waiting.assert_both_batches_passed().await;
}

/// Once the owner's node has left the cluster, nobody answers for the partition until the next
/// schedule names another owner. A unit that has to end before that does not wait for it, and its
/// batch passes.
#[nervix_primitives::test]
async fn a_unit_hands_over_though_the_owner_it_asks_has_left_the_cluster() {
    let authority = TestCertificateAuthority::generate();
    let transport = authority.interconnect("test", &named("node-1")).await;
    let planned = PlannedMove::over(
        transport.clone(),
        Declaration::of(Partitions::One),
        Unit::SINGLE,
        settings(),
    )
    .await;
    let partition = planned.partition(planned.moving);
    let asking = AskingNode::beside(&planned, &transport, &authority).await;
    let acme = tenant("acme");
    asking
        .place(&acme, at(1))
        .await
        .expect("the owner places a key while its node is a member");
    let unit = ReportingUnit::start(&asking.runtime);
    let known = Registry::of(&partition).await;

    asking
        .transport
        .replace_live_nodes(&BTreeSet::from([named("node-3")]));
    let told = unit.hand(&acme).await;
    let handed_over = timeout(WAIT, unit.leave_its_domain().handoff())
        .await
        .expect("the handover waits for no node that left the cluster")
        .expect("the unit answers the handover");
    assert_eq!(handed_over.len(), 1, "the branch of the batch goes on");
    assert_eq!(
        told_in_the_end(told).await,
        AckOutcome::Ack,
        "a unit that ends refuses no batch it holds"
    );
    assert_eq!(
        Registry::of(&partition).await,
        known,
        "nothing reaches the owner that left"
    );
}

/// A unit that ends asks on only as long as the owner it asked can answer. A failed exchange says
/// nothing about that, unless the owner's node left the cluster or the asker's own node stops. An
/// owner that refused has answered.
#[test]
fn an_owner_can_still_answer_a_question_that_only_failed_on_its_way() {
    let node = named::<ClusterNodeName>("node-1");
    let request = "a question about a branch";
    let can_answer = |failure: RequestError| {
        BranchOwnershipError::same_owner_may_answer(
            &Report::new(failure).change_context(BranchOwnershipError::Request),
        )
    };
    assert!(can_answer(RequestError::ConnectionCapacityExhausted {
        node: node.clone(),
        request,
    }));
    assert!(can_answer(RequestError::PeerProcessChanged {
        node: node.clone(),
        request,
        expected: 1,
        actual: 2,
    }));
    assert!(!can_answer(RequestError::TargetLeft {
        node: node.clone(),
        request,
    }));
    assert!(!can_answer(RequestError::ShuttingDown { node, request }));
    assert!(!BranchOwnershipError::same_owner_may_answer(
        &refused_by_the_owner_on_node_3(None)
    ));
}

/// While `by_tenant` grows, a unit keeps the first batch of a key back until it knows that no other
/// unit has the key's branch. The key's partition can begin to move by then. So the batch waits on,
/// before the one behind it, and the unit goes on answering reads.
#[nervix_primitives::test]
async fn a_batch_kept_back_during_a_growth_waits_on_for_a_moving_partition() {
    let authority = TestCertificateAuthority::generate();
    let transport = authority.interconnect("test", &named("node-1")).await;
    let moved = MovedKey::of_the_growth();
    let planned =
        PlannedMove::during_the_growth_over(transport.clone(), &moved, moved.claimant).await;
    let partition = planned.partition(planned.moving);
    let asking = AskingNode::beside(&planned, &transport, &authority).await;
    asking
        .place(&moved.key, at(2))
        .await
        .expect("the key's new partition takes it over before the move");
    let unit = ReportingUnit::start_during_the_growth(&asking.runtime, &moved);
    let kept_back = unit.hand(&moved.key).await;
    unit.until_it_looks_for_a_key().await;
    let copied = planned.copy().await;

    unit.finds_no_key_elsewhere().await;
    timeout(WAIT, asking.until_waiting_for_a_release())
        .await
        .expect("the unit's node follows the releases of the node whose owner rests");
    let named_meanwhile = unit.branches().await;
    assert!(
        named_meanwhile.is_empty(),
        "the unit answers while the batch waits, and has no branch yet: {named_meanwhile:?}"
    );
    let behind_it = unit.hand(&moved.key).await;
    assert_eq!(
        Registry::of(&partition).await,
        copied,
        "the owner records no activity once its registry was copied for a move"
    );

    planned.give_up().await;
    for told in [kept_back, behind_it] {
        nervix_primitives::task::consume_budget().await;
        assert_eq!(
            told_in_the_end(told).await,
            AckOutcome::Ack,
            "the end of the move wakes the batch, and the one behind it follows"
        );
    }
    assert_eq!(unit.branches().await, [Some(moved.key.clone())]);
    let recorded = Registry::of(&partition).await;
    assert!(
        recorded.names(&moved.key) && recorded.branches != copied.branches,
        "the owner that stays records the batches' activity: {recorded:?}"
    );
    unit.stop().await;
}

/// One change can move a partition and replace a processor. What the replacement waits for on a
/// node, here a batch on its way into the processor's relay, can itself wait for the partition. So
/// the node learns of the next owner before anything else.
#[nervix_primitives::test]
async fn a_key_asks_the_next_owner_while_the_rest_of_the_change_waits() {
    let declaration = Declaration {
        payments: Some(AckMode::Attached),
        ..Declaration::of(Partitions::One)
    };
    let planned = PlannedMove::of(declaration, Unit::SINGLE).await;
    let replaced = planned.partition(planned.moving);
    let copied = planned.copy().await;
    let gate = planned.payments_gate(&domain("default"));
    let on_its_way = gate.acquire_dispatch().await;
    let acme = tenant("acme");
    let mut placing = pin!(planned.place(&acme, at(1)));
    assert!(
        poll!(placing.as_mut()).is_pending(),
        "the key waits until the move ends"
    );

    let changed = Declaration {
        payments: Some(AckMode::Detached),
        ..declaration
    };
    let mut installing = pin!(planned.install(changed.schedule(Some(planned.moving))));
    let refused = timeout(WAIT, async {
        nervix_primitives::select! {
            () = installing.as_mut() => panic!("the change waits for the batch on its way"),
            refused = placing.as_mut() => refused,
        }
    })
    .await
    .expect("the key's node learns of the next owner before the change is through")
    .expect_err("node-2 does not run in this test");
    assert!(
        went_to_the_next_owner(&refused),
        "the key asks node-2, which cannot answer: {refused:#}"
    );
    assert_eq!(Registry::of(&replaced).await, copied);

    drop(on_its_way);
    timeout(WAIT, installing)
        .await
        .expect("the change goes on once the batch is through");
}

/// A node changes its domains one after another, and one domain's change can wait for work of that
/// domain. A partition that moves in another domain has nothing to do with that work, so the node
/// learns of its next owner before it changes any domain.
#[nervix_primitives::test]
async fn a_key_asks_the_next_owner_while_the_change_of_another_domain_waits() {
    let planned = PlannedMove::of(Declaration::of(Partitions::One), Unit::SINGLE).await;
    // The node changes this domain first, because its name comes before `default`.
    let another = domain("another");
    let passing_on_in =
        |mode| ScheduledDomain::new(another.clone(), payments_passed_on_in(mode), Vec::new());
    planned.run_beside(passing_on_in(AckMode::Attached)).await;
    let replaced = planned.partition(planned.moving);
    let copied = planned.copy().await;
    let gate = planned.payments_gate(&another);
    let on_its_way = gate.acquire_dispatch().await;
    let acme = tenant("acme");
    let mut placing = pin!(planned.place(&acme, at(1)));
    assert!(
        poll!(placing.as_mut()).is_pending(),
        "the key waits until the move ends"
    );

    let mut installing = pin!(planned.install_all([
        passing_on_in(AckMode::Detached),
        planned.declaration.schedule(Some(planned.moving)),
    ]));
    let refused = timeout(WAIT, async {
        nervix_primitives::select! {
            () = installing.as_mut() => panic!("the other domain waits for the batch on its way"),
            refused = placing.as_mut() => refused,
        }
    })
    .await
    .expect("the key's node learns of the next owner before it changes the other domain")
    .expect_err("node-2 does not run in this test");
    assert!(
        went_to_the_next_owner(&refused),
        "the key asks node-2, which cannot answer: {refused:#}"
    );
    assert_eq!(Registry::of(&replaced).await, copied);

    drop(on_its_way);
    timeout(WAIT, installing)
        .await
        .expect("the change goes on once the batch is through");
}

/// A node that cannot change one of its domains leaves the ones behind it as they are and tries
/// again. The partitions that move in those domains have their next owners all the same.
#[nervix_primitives::test]
async fn a_key_asks_the_next_owner_though_another_domain_cannot_be_changed() {
    let planned = PlannedMove::of(Declaration::of(Partitions::One), Unit::SINGLE).await;
    let domains = planned.run_behind_another().await;
    let replaced = planned.partition(planned.moving);
    let copied = planned.copy().await;
    let acme = tenant("acme");
    let mut placing = pin!(planned.place(&acme, at(1)));
    assert!(
        poll!(placing.as_mut()).is_pending(),
        "the key waits until the move ends"
    );

    let applied = planned.runtime.inner.applied_runtime_revisions.subscribe();
    let applications = applied.borrow().applications();
    planned.commit_behind_a_change_that_fails(&domains).await;
    assert_eq!(
        applied.borrow().applications().checked_sub(applications),
        Some(1),
        "whoever holds what the node ran before looks again after a failed change"
    );

    let refused = timeout(WAIT, placing)
        .await
        .expect("the key's node learns of the next owner though its change failed")
        .expect_err("node-2 does not run in this test");
    assert!(
        went_to_the_next_owner(&refused),
        "the key asks node-2, which cannot answer: {refused:#}"
    );
    assert_eq!(Registry::of(&replaced).await, copied);
}

/// A partition's next owner decides as soon as its node installed it. The rest of the change can
/// still fail on that node, which then tries it again: neither may take back what was decided.
#[nervix_primitives::test]
async fn a_change_that_fails_keeps_the_next_owner_and_what_it_decided() {
    let planned = PlannedMove::of(Declaration::of(Partitions::One), Unit::SINGLE).await;
    planned
        .install(planned.declaration.schedule(Some(planned.moving)))
        .await;
    let elsewhere = planned.state_assignment();

    // The next change brings the partition back, and names a junction that it does not plan.
    let back = ExecutionRevision::from_scheduled(&planned.declaration.schedule(None))
        .expect("the schedule forms a complete revision");
    planned.install_moved(&back).await;
    let here = planned.state_assignment();
    assert_ne!(here, elsewhere, "another node stores the partition now");
    let acme = tenant("acme");
    let incarnation = planned
        .place(&acme, at(1))
        .await
        .expect("the next owner decides at once");
    let decided = Registry::of(&planned.partition(planned.moving)).await;

    for attempt in 1..=2 {
        nervix_primitives::task::consume_budget().await;
        planned.install_moved(&back).await;
        planned.fail_to_change(back.clone()).await;
        assert_eq!(
            Registry::of(&planned.partition(planned.moving)).await,
            decided,
            "attempt {attempt} keeps the next owner"
        );
        assert_eq!(
            planned.state_assignment(),
            here,
            "attempt {attempt} keeps where the next owner's state is stored"
        );
    }
    planned.install(planned.declaration.schedule(None)).await;
    assert_eq!(
        planned
            .place(&acme, at(2))
            .await
            .expect("the owner knows the key"),
        incarnation,
        "the key keeps its branch"
    );
}

/// While a count change moves keys between partitions, a partition that is itself on its way to
/// another node takes no key over: its next owner would not know the key, and the partition that
/// held it would already have forgotten it.
#[nervix_primitives::test]
async fn a_partition_takes_no_key_over_once_its_registry_was_copied_for_a_move() {
    let moved = MovedKey::of_the_growth();
    let planned = PlannedMove::during_the_growth(&moved, moved.claimant).await;
    let holder = planned.partition(moved.holder);
    let claimant = planned.partition(moved.claimant);
    let held = Registry::of(&holder).await;
    let copied = planned.copy().await;

    let mut placing = pin!(planned.place(&moved.key, at(2)));
    let answered = poll!(placing.as_mut());
    assert_eq!(
        Registry::of(&claimant).await,
        copied,
        "the partition takes no key over once its registry was copied for a move"
    );
    assert_eq!(
        Registry::of(&holder).await,
        held,
        "the partition that holds the key keeps it until the move ends"
    );
    assert!(answered.is_pending(), "the key waits until the move ends");

    planned.give_up().await;
    let claimed = timeout(WAIT, placing)
        .await
        .expect("the end of the move wakes the waiting key")
        .expect("the owner that stays takes the key over");
    assert_eq!(
        Some(claimed),
        held.incarnation_of(&moved.key),
        "a claimed key keeps its branch"
    );
    assert!(Registry::of(&claimant).await.names(&moved.key));
    assert!(!Registry::of(&holder).await.names(&moved.key));
}

/// A partition that takes a key over leaves its own owner free while it waits for the partition that
/// holds the key. The copy waits for the whole claim all the same, so a key that is being taken over
/// when the move asks for the copy is in it.
#[nervix_primitives::test]
async fn a_key_that_is_being_taken_over_when_the_copy_is_asked_for_is_in_it() {
    let moved = MovedKey::of_the_growth();
    let planned = PlannedMove::during_the_growth(&moved, moved.claimant).await;
    let holder = planned.partition(moved.holder);
    let held = Registry::of(&holder).await;
    planned.hold().await;

    let default = domain("default");
    let entity = planned.entity();
    let deciding = holder.service.owner.lock().await;
    let mut placing = pin!(planned.place(&moved.key, at(2)));
    assert!(
        poll!(placing.as_mut()).is_pending(),
        "the partition asks for the key and waits for its holder"
    );
    let mut copying = pin!(planned.runtime.copy_parametrizer_partition_for_move(
        &planned.coordination,
        &default,
        &entity,
        planned.moving,
    ));
    assert!(
        poll!(copying.as_mut()).is_pending(),
        "the copy waits for the claim to end"
    );
    drop(deciding);

    let (placed, copied) = timeout(WAIT, join(placing, copying))
        .await
        .expect("the copy follows the claim");
    assert_eq!(
        Some(placed.expect("the partition takes the key over")),
        held.incarnation_of(&moved.key),
        "a claimed key keeps its branch"
    );
    let copied = Registry::copied_in(&copied.expect("the owner copies its registry for the move"));
    assert!(
        copied.names(&moved.key),
        "the copy misses the key: {copied:?}"
    );
}

/// A key can wait for a move of a partition that is not its own any more: the partition that takes
/// it over asks the one that holds it, and that one is on its way to another node.
#[nervix_primitives::test]
async fn a_key_waits_while_the_partition_that_holds_it_moves() {
    let moved = MovedKey::of_the_growth();
    let planned = PlannedMove::during_the_growth(&moved, moved.holder).await;
    let holder = planned.partition(moved.holder);
    let claimant = planned.partition(moved.claimant);
    let copied = planned.copy().await;

    let mut placing = pin!(planned.place(&moved.key, at(2)));
    let answered = poll!(placing.as_mut());
    assert_eq!(
        Registry::of(&holder).await,
        copied,
        "the partition releases no key once its registry was copied for a move"
    );
    assert!(
        !Registry::of(&claimant).await.names(&moved.key),
        "the partition that asks for the key begins no other branch of it"
    );
    assert!(answered.is_pending(), "the key waits until the move ends");

    planned.give_up().await;
    let claimed = timeout(WAIT, placing)
        .await
        .expect("the end of the move wakes the waiting key")
        .expect("the owner that stays releases the key");
    assert_eq!(
        Some(claimed),
        copied.incarnation_of(&moved.key),
        "a claimed key keeps its branch"
    );
    assert!(Registry::of(&claimant).await.names(&moved.key));
    assert!(!Registry::of(&holder).await.names(&moved.key));
}

/// The partition that takes a key over asks the node that decides about the one that holds it. This
/// node knows that node before it changes any domain, so a change it cannot make holds back no key.
#[nervix_primitives::test]
async fn a_key_is_claimed_from_the_next_owner_though_another_domain_cannot_be_changed() {
    let moved = MovedKey::of_the_growth();
    let planned = PlannedMove::during_the_growth(&moved, moved.holder).await;
    let domains = planned.run_behind_another().await;
    let replaced = planned.partition(moved.holder);
    let claimant = planned.partition(moved.claimant);
    let copied = planned.copy().await;
    let undecided = Registry::of(&claimant).await;
    let mut placing = pin!(planned.place(&moved.key, at(2)));
    assert!(
        poll!(placing.as_mut()).is_pending(),
        "the key waits until the move ends"
    );

    planned.commit_behind_a_change_that_fails(&domains).await;
    let refused = timeout(WAIT, placing)
        .await
        .expect("the key's node learns of the next owner though its change failed")
        .expect_err("node-2 does not run in this test");
    assert!(
        was_claimed_from_the_next_owner(&refused),
        "the partition asks node-2 for the key, which cannot answer: {refused:#}"
    );
    assert_eq!(Registry::of(&replaced).await, copied);
    assert_eq!(
        Registry::of(&claimant).await,
        undecided,
        "the partition that asks for the key begins no other branch of it"
    );
}

/// Only the node of the partition that takes a key over asks the node that holds it, so only that
/// node has to know the next owner. A record of the key can wait on another node, which learns of
/// the move first. It asks again once the claiming node knows the next owner as well, whatever
/// keeps the rest of the change waiting there.
#[nervix_primitives::test]
async fn a_key_on_another_node_asks_again_once_the_claiming_node_knows_the_next_owner() {
    let authority = TestCertificateAuthority::generate();
    let transport = authority.interconnect("test", &named("node-1")).await;
    let moved = MovedKey::of_the_growth();
    let planned =
        PlannedMove::during_the_growth_over(transport.clone(), &moved, moved.holder).await;
    let replaced = planned.partition(moved.holder);
    let claimant = planned.partition(moved.claimant);
    let asking = AskingNode::beside(&planned, &transport, &authority).await;
    let copied = planned.copy().await;
    let undecided = Registry::of(&claimant).await;

    // Before the key waits it asks once more after each thing it begins to watch: the schedule of
    // its own node, that of the claiming node, and the releases of the node whose owner rests. It
    // does all of that again once its own node changed.
    let mut placing = pin!(asking.place(&moved.key, at(2)));
    asking.keep_waiting(placing.as_mut(), 4).await;
    let committed = planned.declaration.schedule(Some(planned.moving));
    asking.install(committed.clone()).await;
    asking.keep_waiting(placing.as_mut(), 8).await;

    // The claiming node learns of the next owner first of all. It ends its part of the move only
    // once it has made the whole change, which it does not get to here.
    planned
        .install_moved(
            &ExecutionRevision::from_scheduled(&committed)
                .expect("the committed schedule forms a complete revision"),
        )
        .await;
    let refused = timeout(WAIT, placing)
        .await
        .expect("the key asks again once the claiming node knows the next owner")
        .expect_err("node-2 does not run in this test");
    assert!(
        was_claimed_from_the_next_owner(&refused),
        "node-1 asks node-2 for the key, which cannot answer: {refused:#}"
    );
    assert_eq!(Registry::of(&replaced).await, copied);
    assert_eq!(
        Registry::of(&claimant).await,
        undecided,
        "the partition that asks for the key begins no other branch of it"
    );
}

/// Only the claiming node asks the partition that holds a key, so a key that waits on a third node
/// asks again once the claiming node knows other services, among them the partition's next owner.
#[nervix_primitives::test]
async fn a_key_on_a_third_node_asks_again_once_the_claiming_node_changed_its_services() {
    let mut key = KeyBetweenThreeNodes::start().await;
    let claiming = &key.claiming.runtime.inner;
    claiming
        .handoff_releases
        .announce(HandoffRelease::ServicesChanged);
    timeout(WAIT, key.wait.ended())
        .await
        .expect("the claiming node can know the next owner now");
}

/// A move that is given up changes no service anywhere, and only the node whose owner rests releases
/// the hold of it. A key that waits on a third node asks again then as well, though its own node
/// cannot reach that one: the claiming node can, as it has to for the claim itself.
#[nervix_primitives::test]
async fn a_key_on_a_third_node_asks_again_once_the_move_of_its_holder_is_given_up() {
    let mut key = KeyBetweenThreeNodes::start().await;
    let resting = &key.resting.runtime.inner;
    resting.handoff_releases.announce(HandoffRelease::HoldEnded);
    timeout(WAIT, key.wait.ended())
        .await
        .expect("the owner that stays decides again");
}

/// A node can learn of the next owner while a question is on its way to the one that rested, and
/// then lose its link to that one's node. Its key asks the next owner all the same: it has nothing
/// left to hear from the other node.
#[nervix_primitives::test]
async fn a_key_asks_the_next_owner_though_the_one_that_rested_cannot_be_reached() {
    let authority = TestCertificateAuthority::generate();
    let transport = authority.interconnect("test", &named("node-1")).await;
    let asking = Runtime::default();
    attach_loopback_cluster_over(&asking, &named("node-1"), transport).await;

    // `node-1` regards `node-3` as a member of its cluster and has no link to it.
    ask_beside_a_change(
        &asking,
        1,
        || {
            asking
                .inner
                .handoff_releases
                .announce(HandoffRelease::ServicesChanged);
        },
        || refused_by_the_owner_on_node_3(None),
    )
    .await;
}

/// The same holds for a key that has to be claimed from the owner that rested. The claiming node
/// decides which node is asked for it, so the key has nothing left to hear from the one that rested
/// once the claiming node knows the next owner, whichever of the key's questions that overtakes.
#[nervix_primitives::test]
async fn a_key_asks_a_claiming_node_again_though_the_one_that_rested_cannot_be_reached() {
    let authority = TestCertificateAuthority::generate();
    let transport = authority.interconnect("test", &named("node-1")).await;
    let asking = Runtime::default();
    attach_loopback_cluster_over(&asking, &named("node-1"), transport.clone()).await;
    let run = ClusterNodeIncarnation::new(1);
    let claiming = FollowedRun::start(&authority, &transport, "node-2", run).await;

    // Neither node has a link to `node-3`.
    for refused in 1..=3 {
        nervix_primitives::task::consume_budget().await;
        ask_beside_a_change(
            &asking,
            refused,
            || {
                claiming
                    .runtime
                    .inner
                    .handoff_releases
                    .announce(HandoffRelease::ServicesChanged);
            },
            || refused_by_the_owner_on_node_3(Some(named("node-2"))),
        )
        .await;
    }
}

/// A partition that takes a key over waits for the node that holds it, for as long as that node
/// cannot answer. A change that leaves the partition with its owner waits for none of that.
#[nervix_primitives::test]
async fn an_installation_waits_for_no_claim_of_a_partition_that_goes_on() {
    let claim = UnansweredClaim::prepare().await;
    let mut placing = pin!(claim.planned.place(&claim.moved.key, at(2)));
    claim.next_owner.until_asked(placing.as_mut()).await;

    let committed = claim
        .planned
        .declaration
        .schedule(Some(claim.planned.moving));
    timeout(WAIT, claim.planned.install(committed))
        .await
        .expect("the change waits for no answer of node-2");
    claim.ends_where_it_began(placing).await;
}

/// Neither does a change that fails. The node puts back what it changed, and leaves a partition
/// alone that the change never replaced.
#[nervix_primitives::test]
async fn a_change_that_fails_waits_for_no_claim_of_a_partition_it_left_alone() {
    let claim = UnansweredClaim::prepare().await;
    let mut placing = pin!(claim.planned.place(&claim.moved.key, at(2)));
    claim.next_owner.until_asked(placing.as_mut()).await;

    timeout(WAIT, claim.planned.fail_to_change(claim.committed()))
        .await
        .expect("the node puts back what it changed and waits for no answer of node-2");
    claim.ends_where_it_began(placing).await;
}

/// The node also takes back what a change that failed set on a partition it left with its owner.
#[nervix_primitives::test]
async fn a_change_that_fails_takes_back_the_branch_limit_it_set() {
    let planned = PlannedMove::of(Declaration::of(Partitions::One), Unit::SINGLE).await;
    let partition = planned.partition(planned.moving);
    let warm = tenant("warm");
    planned
        .place(&warm, at(1))
        .await
        .expect("the owner places a key before the change");

    planned.fail_to_change(planned.lowered_limit()).await;
    planned.still_runs(&partition).await;
    let acme = tenant("acme");
    planned
        .place(&acme, at(2))
        .await
        .expect("the owner places a key after the change failed");
    let decided = Registry::of(&partition).await;
    assert!(
        decided.names(&warm) && decided.names(&acme),
        "the partition has room for both keys again: {decided:?}"
    );
}

/// A count change gives each partition a service of the next epoch, and sets the one before aside
/// until the whole cluster runs the change. When the change fails, the service before goes on,
/// whether the node had built the next owner or could not. The end of what was set aside is not its
/// end.
#[nervix_primitives::test]
async fn a_partition_goes_on_when_its_count_change_fails() {
    let planned = PlannedMove::of(Declaration::of(Partitions::Two), Unit::partition(0)).await;
    let partition = planned.partition(planned.moving);
    let grown = Declaration::of(Partitions::FourGrownFromTwo).schedule(None);
    let grown =
        ExecutionRevision::from_scheduled(&grown).expect("the growth forms a complete revision");

    planned.fail_to_change(grown.clone()).await;
    planned.still_runs(&partition).await;

    // Without a place to store its registry the next owner cannot be built.
    let running = planned
        .runtime
        .snapshot_parametrizer_partition_services(&domain("default"));
    planned
        .runtime
        .state_assignment_for_unit(&partition_key(&partition.service.subject))
        .store(None);
    let failed = planned
        .runtime
        .install_parametrizer_partitions(&domain("default"), &grown, &named("node-1"))
        .await
        .expect_err("nothing says where the next owner stores its registry");
    assert!(
        matches!(
            failed.current_context(),
            BranchOwnershipError::StatePlacement
        ),
        "{failed:#}"
    );
    planned
        .runtime
        .restore_parametrizer_partition_services(&domain("default"), running)
        .await;
    planned.still_runs(&partition).await;
}

/// A new key waits as well while a partition rests that may hold it from before a count change,
/// though nobody holds it. Once the count change ended on the node of the key's own partition, that
/// one needs no answer of the other any more, and the key begins its branch there.
#[nervix_primitives::test]
async fn a_key_waits_for_no_other_partition_once_its_own_left_the_count_change() {
    let moved = MovedKey::of_the_growth();
    let mut planned = PlannedMove::of(Declaration::of(Partitions::Two), moved.holder).await;
    planned.declaration = Declaration::of(Partitions::FourGrownFromTwo);
    planned.install(planned.declaration.schedule(None)).await;
    let claimant = planned.partition(moved.claimant);
    planned.copy().await;
    let mut placing = pin!(planned.place(&moved.key, at(1)));
    assert!(
        poll!(placing.as_mut()).is_pending(),
        "the partition that may hold the key rests"
    );

    let mut kept = BTreeSet::new();
    for service in &planned.runtime.inner.parametrizer_partitions {
        kept.insert(service.key().unit);
    }
    planned
        .runtime
        .retire_partition_owner_transitions(&domain("default"), &planned.entity(), &kept)
        .await;
    let placed = timeout(WAIT, placing)
        .await
        .expect("the end of the count change wakes the waiting key")
        .expect("the key's own partition decides about it");
    assert_eq!(
        Registry::of(&claimant).await.incarnation_of(&moved.key),
        Some(placed)
    );
}

/// A node that builds a domain installs its partitions before the domain itself, and answers other
/// nodes from then on. A key that another partition holds goes on with its branch then as well.
#[nervix_primitives::test]
async fn a_key_is_taken_over_while_its_node_still_builds_the_domain() {
    let moved = MovedKey::of_the_growth();
    let planned = PlannedMove::during_the_growth(&moved, moved.holder).await;
    let holder = planned.partition(moved.holder);
    let held = Registry::of(&holder).await;
    let _built_last = planned.take_the_domain_off();

    let placed = planned
        .answer_another_node(&moved.key, at(2))
        .await
        .expect("the partition takes the key over");
    assert_eq!(
        Some(placed),
        held.incarnation_of(&moved.key),
        "a claimed key keeps its branch"
    );
    assert!(!Registry::of(&holder).await.names(&moved.key));
}

/// A node installs the partitions of a domain one after another, so one of them can be asked for a
/// key before the node knows the partition that may hold it. That is no sign that nobody holds it.
#[nervix_primitives::test]
async fn a_key_begins_no_other_branch_while_its_node_does_not_know_who_may_hold_it() {
    let moved = MovedKey::of_the_growth();
    let planned = PlannedMove::during_the_growth(&moved, moved.holder).await;
    let holder = planned.partition(moved.holder);
    let claimant = planned.partition(moved.claimant);
    let held = Registry::of(&holder).await;
    let undecided = Registry::of(&claimant).await;
    let _built_last = planned.take_the_domain_off();
    planned
        .runtime
        .withdraw_partition_service(&partition_key(&holder.service.subject))
        .expect("the node has a service of every partition");

    let refused = planned.answer_another_node(&moved.key, at(2)).await;
    assert_eq!(
        Registry::of(&claimant).await,
        undecided,
        "the partition begins no other branch of the key"
    );
    assert!(
        matches!(refused, Err(RemoteOperationFailure::Failed { .. })),
        "the node that asked tries again: {refused:?}"
    );

    planned.runtime.install_partition_service(&holder.service);
    let placed = planned
        .answer_another_node(&moved.key, at(3))
        .await
        .expect("the partition takes the key over");
    assert_eq!(
        Some(placed),
        held.incarnation_of(&moved.key),
        "a claimed key keeps its branch"
    );
}

/// A partition that is on its way to another node gives no key to another partition: its next owner
/// would start with the key again, although the other partition has it.
#[nervix_primitives::test]
async fn a_partition_releases_no_key_once_its_registry_was_copied_for_a_move() {
    let moved = MovedKey::of_the_growth();
    let planned = PlannedMove::during_the_growth(&moved, moved.holder).await;
    let holder = planned.partition(moved.holder);
    let copied = planned.copy().await;

    let answered = planned.claim(&moved, PartitionClaimStep::Release).await;
    assert_eq!(
        Registry::of(&holder).await,
        copied,
        "the partition releases no key once its registry was copied for a move"
    );
    assert!(
        matches!(answered, Err(RemoteOperationFailure::NotReady { .. })),
        "the partition that asked tries again after the move: {answered:?}"
    );

    planned.give_up().await;
    let released = planned.claim(&moved, PartitionClaimStep::Release).await;
    assert!(
        matches!(
            released,
            Ok(PartitionTransitionAnswer::Claim(
                PartitionClaimOutcome::Released { .. }
            ))
        ),
        "the owner that stays releases the key: {released:?}"
    );
}

/// The last step of a claim deletes the key at the partition that held it. Done after the copy, it
/// would come back with the partition's next owner.
#[nervix_primitives::test]
async fn a_partition_forgets_no_key_once_its_registry_was_copied_for_a_move() {
    let moved = MovedKey::of_the_growth();
    let planned = PlannedMove::during_the_growth(&moved, moved.holder).await;
    let holder = planned.partition(moved.holder);
    planned
        .claim(&moved, PartitionClaimStep::Release)
        .await
        .expect("the partition releases the key before the move");
    let copied = planned.copy().await;

    let answered = planned.claim(&moved, PartitionClaimStep::Forget).await;
    assert_eq!(
        Registry::of(&holder).await,
        copied,
        "the partition forgets no key once its registry was copied for a move"
    );
    assert!(
        matches!(answered, Err(RemoteOperationFailure::NotReady { .. })),
        "the partition that asked tries again after the move: {answered:?}"
    );

    planned.give_up().await;
    let forgotten = planned.claim(&moved, PartitionClaimStep::Forget).await;
    assert!(
        matches!(forgotten, Ok(PartitionTransitionAnswer::Forgotten)),
        "the owner that stays forgets the key: {forgotten:?}"
    );
    assert!(!Registry::of(&holder).await.names(&moved.key));
}

/// A claim can wait for the owner's lock while the node installs a schedule that gives the
/// partition away. The owner it then reaches no longer speaks for the partition.
#[nervix_primitives::test]
async fn a_claim_changes_nothing_at_an_owner_that_was_replaced_while_it_waited() {
    let moved = MovedKey::of_the_growth();
    let planned = PlannedMove::during_the_growth(&moved, moved.holder).await;
    let replaced = planned.partition(moved.holder);
    let decided = Registry::of(&replaced).await;

    let mut claiming = pin!(planned.claim(&moved, PartitionClaimStep::Release));
    let deciding = replaced.service.owner.lock().await;
    assert!(
        poll!(claiming.as_mut()).is_pending(),
        "the claim waits for the owner"
    );
    let next_subject = planned.subject(moved.holder);
    let next = ParametrizerPartitionService::new(
        next_subject.clone(),
        None,
        named("node-2"),
        replaced.service.partitioning,
        tenant_order(),
        planned.runtime.next_branch_place_request(),
        replaced.service.freeze.clone(),
        planned
            .runtime
            .parametrizer_branch_changes(&next_subject.domain, &next_subject.parametrizer),
    );
    planned.runtime.install_partition_service(&next);
    drop(deciding);

    let answered = timeout(WAIT, claiming)
        .await
        .expect("the claim is answered once it has the owner");
    assert_eq!(
        Registry::of(&replaced).await,
        decided,
        "a replaced owner decides nothing"
    );
    assert!(
        matches!(answered, Err(RemoteOperationFailure::NotReady { .. })),
        "the partition that asked tries again at the next owner: {answered:?}"
    );
}

/// The copy can wait for the owner's lock as well, while the node builds the domain again. The
/// owner it then reaches does not know what the one in its place decided, so the move fails.
#[nervix_primitives::test]
async fn a_move_copies_no_owner_that_was_replaced_while_the_copy_waited() {
    let planned = PlannedMove::of(Declaration::of(Partitions::One), Unit::SINGLE).await;
    let replaced = planned.partition(planned.moving);
    planned.hold().await;

    let default = domain("default");
    let entity = planned.entity();
    let deciding = replaced.service.owner.lock().await;
    let mut copying = pin!(planned.runtime.copy_parametrizer_partition_for_move(
        &planned.coordination,
        &default,
        &entity,
        planned.moving,
    ));
    assert!(
        poll!(copying.as_mut()).is_pending(),
        "the copy waits for the owner"
    );
    let next_subject = planned.subject(planned.moving);
    let next = ParametrizerPartitionService::new(
        next_subject.clone(),
        Some(ParametrizerPartition::new(
            next_subject.clone(),
            Some(nonzero_capacity(1)),
            WAIT,
            Vec::new(),
            tenant_order(),
            nervix_models::CheckpointLineage::new(1).into(),
        )),
        named("node-1"),
        replaced.service.partitioning,
        tenant_order(),
        planned.runtime.next_branch_place_request(),
        replaced.service.freeze.clone(),
        planned
            .runtime
            .parametrizer_branch_changes(&next_subject.domain, &next_subject.parametrizer),
    );
    planned.runtime.install_partition_service(&next);
    drop(deciding);

    let refused = timeout(WAIT, copying)
        .await
        .expect("the copy is answered once it has the owner")
        .expect_err("a move starts from no owner that this node replaced");
    assert!(
        matches!(refused.current_context(), BranchOwnershipError::Unavailable),
        "the move fails and can be tried again: {refused:#}"
    );
    assert!(
        !next.freeze.is_copied(),
        "the owner in its place goes on deciding"
    );
}

/// A node that cannot install a revision piece by piece builds the domain again. An owner that was
/// built again during a move rests like the one before it, and a lower share of the branch limit
/// evicts nothing.
#[nervix_primitives::test]
async fn an_owner_that_was_built_again_rests_until_the_move_ends() {
    let planned = PlannedMove::of(Declaration::of(Partitions::One), Unit::SINGLE).await;
    for (name, accepted_at) in [("warm", at(1)), ("acme", at(2))] {
        planned
            .place(&tenant(name), accepted_at)
            .await
            .expect("the owner places a key before the move");
    }
    let copied = planned.copy().await;
    planned
        .runtime
        .stop_parametrizer_partition_services(&domain("default"))
        .await;
    planned.lower_the_limit().await;

    let rebuilt = planned.partition(planned.moving);
    let globex = tenant("globex");
    let mut placing = pin!(planned.place(&globex, at(3)));
    let answered = poll!(placing.as_mut());
    assert_eq!(
        Registry::of(&rebuilt).await,
        copied,
        "an owner that was built again decides nothing while the move goes on"
    );
    assert!(answered.is_pending(), "the key waits until the move ends");

    planned.give_up().await;
    timeout(WAIT, placing)
        .await
        .expect("the end of the move wakes the waiting key")
        .expect("the owner that stays places the key");
    let decided = Registry::of(&rebuilt).await;
    assert!(
        decided.names(&globex) && decided.branches.len() == 1,
        "the owner that stays enforces its lowered share: {decided:?}"
    );
}

/// The next owner would bring an expired branch back without its state, so a branch that becomes
/// idle after the copy stays until the move ends.
#[nervix_primitives::test]
async fn a_partition_expires_no_branch_once_its_registry_was_copied_for_a_move() {
    const SCAN: Duration = Duration::from_millis(20);
    let planned = PlannedMove::with_settings(
        Declaration::of(Partitions::One),
        Unit::SINGLE,
        settings_scanning_every(SCAN),
    )
    .await;
    let partition = planned.partition(planned.moving);
    let warm = tenant("warm");
    let now = planned
        .runtime
        .bind_domain_clock(&domain("default"))
        .expect("the domain runs")
        .snapshot()
        .expect("the domain's clock runs")
        .now();
    planned
        .place(&warm, now)
        .await
        .expect("the owner places a key before the move");
    let copied = planned.copy().await;
    // The branch would have lived for five minutes. From here every scan finds it idle.
    partition
        .service
        .owner
        .lock()
        .await
        .as_mut()
        .expect("this node decides about the partition's branches")
        .ttl = Duration::ZERO;
    let mut removals = partition.service.changes();

    // Give the owner's scans the chance to end the branch before looking.
    sleep(
        SCAN.checked_mul(10)
            .expect("ten short scans fit a duration"),
    )
    .await;
    assert_eq!(
        Registry::of(&partition).await,
        copied,
        "the owner expires no branch once its registry was copied for a move"
    );

    planned.give_up().await;
    timeout(WAIT, async {
        while partition.service.view.load().entry(&warm).is_some() {
            removals
                .changed()
                .await
                .expect("the partition's service announces its removals");
        }
    })
    .await
    .expect("the owner that stays goes on ending idle branches");
}

/// A node can install another revision of the domain while one of its partitions waits to move. A
/// lower share of the branch limit evicts nothing until the move ends.
#[nervix_primitives::test]
async fn a_partition_evicts_no_branch_once_its_registry_was_copied_for_a_move() {
    let planned = PlannedMove::of(Declaration::of(Partitions::One), Unit::SINGLE).await;
    let partition = planned.partition(planned.moving);
    for (name, accepted_at) in [("warm", at(1)), ("acme", at(2))] {
        planned
            .place(&tenant(name), accepted_at)
            .await
            .expect("the owner places a key before the move");
    }
    let copied = planned.copy().await;

    planned.lower_the_limit().await;
    assert_eq!(
        Registry::of(&partition).await,
        copied,
        "the owner evicts no branch once its registry was copied for a move"
    );

    planned.give_up().await;
    planned
        .place(&tenant("globex"), at(3))
        .await
        .expect("the owner that stays places a key");
    let decided = Registry::of(&partition).await;
    assert!(
        decided.names(&tenant("globex")) && decided.branches.len() == 1,
        "the owner that stays enforces its lowered share: {decided:?}"
    );
}

/// Once a node builds the next epoch's owner for a partition, the former epoch's owner rests for
/// new placements (refusing late-switching nodes with `MovingUnit` so they carry the batch across
/// their swap) and forwards activity reports for already-known branches into its local successor
/// before answering.
#[nervix_primitives::test]
async fn a_former_owner_refuses_place_and_forwards_report_once_its_successor_is_built() {
    let warm = (0_u32..)
        .map(|i| tenant(&format!("stay-warm-{i}")))
        .find(|key| Partitions::Two.unit_of(key) == Partitions::FourGrownFromTwo.unit_of(key))
        .expect("a key stays in its partition across 2 -> 4");
    let unit = Partitions::Two.unit_of(&warm);
    let planned = PlannedMove::of(Declaration::of(Partitions::Two), unit).await;
    let node_1 = named::<ClusterNodeName>("node-1");
    let subject_epoch_1 = planned.subject(unit);
    let old_service = planned.partition(unit).service;

    let incarnation = planned
        .place(&warm, at(1))
        .await
        .expect("epoch 1 owner decides before count switch");
    let before = Registry::of(&TestBranchPartition {
        service: old_service.clone(),
    })
    .await;

    planned
        .install(Declaration::of(Partitions::FourGrownFromTwo).schedule(None))
        .await;
    let new_service = planned.partition(unit).service;

    let acme = tenant("acme");
    let place_failure = planned
        .runtime
        .answer_branch_ownership(
            &node_1,
            BranchOwnershipRequest::Place {
                subject: subject_epoch_1.clone(),
                key: BranchKey::to_remote_key(&Some(acme)),
                source: node_1.clone(),
                request: 7,
                mode: BranchPlaceMode::EvictBusy,
                accepted_at: at(2),
            },
        )
        .await
        .expect_err("former owner with successor must refuse place");
    assert!(
        matches!(
            place_failure,
            RemoteOperationFailure::NotReady {
                subject: RemoteOperationSubject::MovingUnit { .. }
            }
        ),
        "expected resting MovingUnit refusal on place, got {place_failure:?}"
    );
    assert_eq!(
        Registry::of(&TestBranchPartition {
            service: old_service.clone(),
        })
        .await,
        before,
        "refused place must not mutate former owner registry"
    );

    let report_answer = planned
        .runtime
        .answer_branch_ownership(
            &node_1,
            BranchOwnershipRequest::Report {
                subject: subject_epoch_1,
                key: BranchKey::to_remote_key(&Some(warm.clone())),
                incarnation,
                source: BranchActivitySource::EntrypointInput,
                accepted_at: at(3),
            },
        )
        .await
        .expect("former owner with local successor must forward known-branch activity report");
    assert_eq!(report_answer, BranchOwnershipAnswer::Reported);

    let successor_activity = new_service
        .owner
        .lock()
        .await
        .as_ref()
        .expect("epoch 2 owner exists")
        .registry
        .snapshot_entries()
        .into_iter()
        .find(|entry| entry.key == warm)
        .expect("successor holds warm")
        .last_ingestion;
    assert_eq!(
        successor_activity,
        at(3),
        "forwarded activity report must update the successor owner's last_ingestion"
    );
}

/// Once a partition's successor is built, the former owner skips TTL expiry, branch-limit
/// eviction, and registry persistence so it never diverges from its successor.
#[nervix_primitives::test]
async fn a_former_owner_skips_ttl_expiry_and_limit_eviction_once_its_successor_is_built() {
    const SCAN: Duration = Duration::from_millis(20);
    let first = tenant("warm");
    let unit = Partitions::Two.unit_of(&first);
    let second = (0_u32..)
        .map(|i| tenant(&format!("peer-{i}")))
        .find(|key| Partitions::Two.unit_of(key) == unit)
        .expect("two partitions share the key space");
    let planned = PlannedMove::with_settings(
        Declaration::of(Partitions::Two),
        unit,
        settings_scanning_every(SCAN),
    )
    .await;
    let old_service = planned.partition(unit).service;
    planned
        .place(&first, at(1))
        .await
        .expect("epoch 1 owner places first key");
    planned
        .place(&second, at(2))
        .await
        .expect("epoch 1 owner places second key");
    let before = Registry::of(&TestBranchPartition {
        service: old_service.clone(),
    })
    .await;

    planned
        .install(Declaration::of(Partitions::FourGrownFromTwo).schedule(None))
        .await;

    {
        let mut guard = old_service.owner.lock().await;
        let owner = guard.as_mut().expect("former owner still exists");
        assert!(owner.has_successor);
        owner.ttl = Duration::ZERO;
        owner.limit = Some(NonZeroUsize::new(1).expect("positive limit"));
        owner.limit_needs_trim = true;
        planned
            .runtime
            .enforce_installed_partition_limit(owner, Some(&old_service))
            .expect("limit enforcement succeeds as a no-op while superseded");
        let saved = planned
            .runtime
            .persist_partition_registry(owner)
            .expect("superseded persistence succeeds as Superseded");
        assert_eq!(saved, RegistrySave::Superseded);
    }

    sleep(
        SCAN.checked_mul(10)
            .expect("ten short scans fit a duration"),
    )
    .await;
    assert_eq!(
        Registry::of(&TestBranchPartition {
            service: old_service,
        })
        .await,
        before,
        "resting former owner must not expire or evict branches"
    );
}

/// Rolling back a partition count switch restores the former owner, clears `has_successor`,
/// announces `HoldEnded` to waiting callers, and preserves every branch decided before the switch.
#[nervix_primitives::test]
async fn a_rolled_back_partition_count_switch_unrests_the_former_owner_and_wakes_waiters() {
    let warm = tenant("warm");
    let unit = Partitions::Two.unit_of(&warm);
    let planned = PlannedMove::of(Declaration::of(Partitions::Two), unit).await;
    let domain = domain("default");
    let old_service = planned.partition(unit).service;

    planned
        .place(&warm, at(1))
        .await
        .expect("epoch 1 owner places warm");

    let snapshot = planned
        .runtime
        .snapshot_parametrizer_partition_services(&domain);
    planned
        .install(Declaration::of(Partitions::FourGrownFromTwo).schedule(None))
        .await;
    assert!(
        matches!(
            planned
                .runtime
                .partition_owner_readiness(&old_service)
                .await,
            OwnerReadiness::Rests
        ),
        "former owner rests after successor is built"
    );

    let mut hold_watch = planned
        .runtime
        .inner
        .handoff_releases
        .subscribe(HandoffRelease::HoldEnded);
    planned
        .runtime
        .restore_parametrizer_partition_services(&domain, snapshot)
        .await;
    timeout(WAIT, hold_watch.changed())
        .await
        .expect("rollback announces HoldEnded to wake resting waiters");

    let acme = tenant("acme");
    {
        let mut owner = planned
            .runtime
            .partition_owner_for_request(&old_service)
            .await
            .expect("restored former owner decides again");
        assert!(!owner.has_successor);
        let ordered = owner
            .table
            .ordered(acme.clone())
            .expect("key orders under tenant_key");
        owner.place(ordered, at(2));
    }
    let after = Registry::of(&TestBranchPartition {
        service: old_service,
    })
    .await;
    assert!(after.names(&warm), "warm branch survives rollback");
    assert!(after.names(&acme), "new branch places after rollback");
}

/// A newly built successor defers branch TTL expiry while cluster activation is pending and for
/// one full TTL window after activation so waiting activity from late-switching servers arrives
/// before any retained branch expires.
#[nervix_primitives::test]
async fn a_new_epoch_owner_defers_ttl_expiry_until_cluster_activation_and_grace_window() {
    const SCAN: Duration = Duration::from_millis(20);
    let warm = (0_u32..)
        .map(|i| tenant(&format!("stay-{i}")))
        .find(|key| Partitions::Two.unit_of(key) == Partitions::FourGrownFromTwo.unit_of(key))
        .expect("some key stays in the same partition when growing from two to four");
    let unit = Partitions::Two.unit_of(&warm);
    let planned = PlannedMove::with_settings(
        Declaration::of(Partitions::Two),
        unit,
        settings_scanning_every(SCAN),
    )
    .await;
    let domain = domain("default");
    planned
        .place(&warm, at(1))
        .await
        .expect("epoch 1 owner places warm");

    planned
        .install(Declaration::of(Partitions::FourGrownFromTwo).schedule(None))
        .await;
    let subject_epoch_2 = BranchPartitionSubject {
        domain: domain.clone(),
        parametrizer: named("by_tenant"),
        unit,
        epoch: PartitionEpochNumber::FIRST.next(),
    };
    let new_service = planned
        .runtime
        .branch_partition_service(&subject_epoch_2)
        .expect("epoch 2 service is installed");
    {
        let mut guard = new_service.owner.lock().await;
        let owner = guard.as_mut().expect("epoch 2 owner runs here");
        assert!(owner.awaiting_activation);
        owner.ttl = Duration::from_millis(120);
    }

    sleep(Duration::from_millis(250)).await;
    assert!(
        new_service.view.load().entry(&warm).is_some(),
        "successor must not expire retained branches before cluster activation"
    );

    let mut removals = new_service.changes();
    planned
        .runtime
        .retire_previous_parametrizer_partitions(None)
        .await;
    {
        let guard = new_service.owner.lock().await;
        let owner = guard.as_ref().expect("epoch 2 owner runs here");
        assert!(!owner.awaiting_activation);
        assert!(owner.activation_floor.is_some());
    }
    sleep(Duration::from_millis(30)).await;
    assert!(
        new_service.view.load().entry(&warm).is_some(),
        "successor must keep retained branches during the post-activation grace window"
    );

    timeout(WAIT, async {
        while new_service.view.load().entry(&warm).is_some() {
            removals
                .changed()
                .await
                .expect("partition service announces removals");
        }
    })
    .await
    .expect("idle retained branch expires once the post-activation grace window passes");
}
