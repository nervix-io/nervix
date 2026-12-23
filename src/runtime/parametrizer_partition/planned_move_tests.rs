//! What the owner of a parametrizer partition may still decide once its registry was copied for a
//! planned move.
//!
//! Layer: test harness.
//! - **Owns.** The places, reports, claims and maintenance that reach an owner between that copy
//!   and the end of the move, whether the move is committed or given up, and what a processor unit
//!   does while one of its batches waits for that end.
//! - **Depends on.** The production hold, copy, installation and release of one node's runtime, a
//!   state store, a loopback cluster of one node, a second node that asks the first one, and the
//!   production loop of a processor unit on it.
//! - **Must not know.** How the leader of a move drives its steps on the other nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU16, NonZeroU64},
    pin::pin,
    time::Duration,
};

use futures_util::{future::join, poll};
use nervix_execution::Executor;
use nervix_interconnect::{EntityGatePurpose, OwnershipHandoffSelection, RequestError, Transport};
use nervix_models::{
    ClusterNodeIncarnation, ClusterSchedule, CoordinationIdentity, CreateParametrizer,
    CreateSchema, DataPlaneSettings, EntityGateTargets, Model, NodeUnitRef,
    OwnershipStateRecoveryOutcome, OwnershipTransition, ParametrizerPartitionEpoch,
    ParametrizerPartitions, ParseAsType, PartitionTransition, ResolvedParametrization,
    ResolvedParametrizerPartitions, ScheduledDomain, SchemaField, StateInspectionBranchSelection,
};
use nervix_primitives::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{sleep, timeout},
};
use nonzero_ext::nonzero;

use super::super::{
    tests::{at, tenant},
    *,
};
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_interconnect},
    registry::OwnershipFingerprints,
    runtime::{
        BranchTemplate, EntityGateLease, ProcessorNodeCommand, ProcessorRuntimeContext,
        ProcessorUnitRead, RelayBroadcast, RelayRecordBatch, RelayRuntimeFanIn, RuntimeEnvironment,
        RuntimeSettings, decode_branch_lru_snapshot,
        processor_branch_task::{ProcessorNodeChannels, run_processor_node_runtime},
        test_fixtures::{
            ReleaseQuestions, attach_loopback_cluster_over, connect_transports, domain,
            junction_branch_template, named, nonzero_capacity, publish_state_identity,
            scheduled_model, serve_handoff_releases, test_schema, unpaced_domain_state,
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
    /// Four partitions, to which keys still move from the two the parametrizer had before.
    FourGrownFromTwo,
}

impl Partitions {
    const BEFORE_THE_CHANGE: NonZeroU16 = nonzero!(2u16);

    fn count(self) -> NonZeroU16 {
        match self {
            Self::One => NonZeroU16::MIN,
            Self::FourGrownFromTwo => nonzero!(4u16),
        }
    }

    /// The epoch a count change began, while its keys still move.
    fn epoch(self) -> Option<ParametrizerPartitionEpoch> {
        match self {
            Self::One => None,
            Self::FourGrownFromTwo => Some(ParametrizerPartitionEpoch {
                number: PartitionEpochNumber::FIRST.next(),
                partitions: ResolvedParametrizerPartitions::Direct(self.count()),
                transition: Some(PartitionTransition {
                    previous: ResolvedParametrizerPartitions::Direct(Self::BEFORE_THE_CHANGE),
                }),
            }),
        }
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
        let partition_of = |count, key: &BranchKey| {
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(count))
                .unit_of(&Some(key.clone()))
                .expect("a declared count places every key")
        };
        (0_u32..)
            .find_map(|index| {
                let key = tenant(&format!("tenant-{index}"));
                let holder = partition_of(Partitions::BEFORE_THE_CHANGE, &key);
                let claimant = partition_of(Partitions::FourGrownFromTwo.count(), &key);
                (holder != claimant).then_some(Self {
                    key,
                    holder,
                    claimant,
                })
            })
            .expect("growing to four partitions moves some key")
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

    fn names(&self, key: &BranchKey) -> bool {
        self.branches
            .iter()
            .any(|branch| branch.key == key.as_str())
    }
}

/// What a schedule says about `by_tenant`.
#[derive(Clone, Copy)]
struct Declaration {
    partitions: Partitions,
    max_branches: NonZeroU64,
}

impl Declaration {
    fn of(partitions: Partitions) -> Self {
        Self {
            partitions,
            max_branches: nonzero!(1024u64),
        }
    }

    /// The schedule of `default` that places every partition on `node-1`, except `moved`, which the
    /// committed move gives to `node-2`.
    fn schedule(self, moved: Option<Unit>) -> ScheduledDomain {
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
            ResolvedParametrizerPartitions::Direct(self.partitions.count()),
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
        let schedule = ScheduledDomain::new(
            domain("default"),
            vec![scheduled_model(Model::Schema(key)), parametrizer],
            Vec::new(),
        );
        match self.partitions.epoch() {
            Some(epoch) => {
                schedule.with_partition_epochs(BTreeMap::from([(named("by_tenant"), epoch)]))
            }
            None => schedule,
        }
    }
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

    async fn install(&self, schedule: ScheduledDomain) {
        self.runtime
            .apply_cluster_schedule(&named("node-1"), &ClusterSchedule::from_iter([schedule]))
            .await
            .expect("the node installs the committed schedule");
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

    /// Asks for a branch of `key`, as an entry point does with the first record of the key in hand.
    async fn place(
        &self,
        key: &BranchKey,
        accepted_at: Timestamp,
    ) -> error_stack::Result<u64, BranchOwnershipError> {
        self.runtime
            .place_entrypoint_branch(
                &domain("default"),
                &named("by_tenant"),
                key,
                accepted_at,
                self.runtime.next_branch_place_request(),
            )
            .await
    }

    /// Reports a record of the branch `incarnation` of `key`, as an entry point does before it lets
    /// the record in.
    async fn report(
        &self,
        key: &BranchKey,
        incarnation: u64,
        accepted_at: Timestamp,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        self.runtime
            .report_entrypoint_branch_activity(
                &domain("default"),
                &named("by_tenant"),
                key,
                incarnation,
                accepted_at,
            )
            .await
    }

    /// Asks the partition that holds `moved` to take `step`, as the partition that takes the key
    /// over does.
    async fn claim(
        &self,
        moved: &MovedKey,
        step: PartitionClaimStep,
    ) -> Result<PartitionClaimOutcome, RemoteOperationFailure> {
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

    /// Installs a revision that lowers the branch limit of `by_tenant` to one and moves nothing.
    async fn lower_the_limit(&self) {
        let lowered = Declaration {
            max_branches: NonZeroU64::MIN,
            ..self.declaration
        };
        self.runtime
            .install_parametrizer_partitions(
                &domain("default"),
                &ExecutionRevision::from_scheduled(&lowered.schedule(None))
                    .expect("the lowered limit forms a complete revision"),
                &named("node-1"),
            )
            .await
            .expect("the node installs the lowered limit");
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
            .state_placement_for_unit(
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
        let mut branches = Vec::new();
        for entry in decode_branch_lru_snapshot(&copied.payload).expect("the copy decodes") {
            branches.push(RecordedBranch::of(BranchSnapshotEntry {
                key: entry.key.expect("a partition's branches have keys"),
                last_ingestion: entry.last_ingestion,
                incarnation: entry.incarnation,
            }));
        }
        Registry {
            version: copied.lsm,
            branches,
        }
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

/// Whether `refused` came back because the question went to `node-2`. No test runs that node, and
/// the membership of the others does not list it, so what it is asked fails at once.
fn went_to_the_next_owner(refused: &Report<BranchOwnershipError>) -> bool {
    matches!(
        refused.downcast_ref::<RequestError>(),
        Some(RequestError::TargetLeft { node, .. }) if node == &named::<ClusterNodeName>("node-2")
    )
}

/// `node-3`, which takes no part in the move. Its entry points ask `node-1` about every key.
struct AskingNode {
    runtime: Runtime,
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
                    BranchOwnershipResponse { result }
                }
            })
            .expect("node-1 answers its partitions' askers once");
        let deciding = planned.runtime.clone();
        owner
            .register_handler::<BranchTablePageRequest, _, _>(move |_context, request| {
                let deciding = deciding.clone();
                async move { deciding.answer_branch_table_page(request) }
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
        self.runtime
            .place_entrypoint_branch(
                &domain("default"),
                &named("by_tenant"),
                key,
                accepted_at,
                self.runtime.next_branch_place_request(),
            )
            .await
    }

    /// Resolves once `node-1` refused a key of this node twice and holds the node's question about
    /// its releases. The key follows them since before its second question, so from now on only the
    /// end of the move or another schedule can wake it.
    async fn until_waiting_for_a_release(&self) {
        let mut refused = self.refused.clone();
        refused
            .wait_for(|refused| *refused == 2)
            .await
            .expect("node-1 answers its partitions' askers for as long as the test runs");
        let mut questions = self.questions.clone();
        questions
            .wait_for(|seen| seen.asked == 2 && seen.open == 1)
            .await
            .expect("node-1 answers questions for as long as the test runs");
    }
}

/// The running unit of a junction that `by_tenant` parametrizes. It reports every batch it takes to
/// the partition of the batch's key.
struct ReportingUnit {
    input: RelayBroadcast<RelayRecordBatch>,
    reads: mpsc::Sender<ProcessorUnitRead>,
    shutdown: watch::Sender<bool>,
    /// The unit takes commands for as long as somebody can send them.
    _commands: mpsc::Sender<ProcessorNodeCommand>,
    task: JoinHandle<()>,
}

impl ReportingUnit {
    fn start(runtime: &Runtime) -> Self {
        let junction = named::<ModelName>("route_orders");
        publish_state_identity(
            runtime,
            &domain("default"),
            ModelKind::Junction,
            junction.clone(),
        );
        let template = BranchTemplate {
            parametrizer: Some(named("by_tenant")),
            ..junction_branch_template(junction.as_str(), "orders")
        };
        let input = RelayBroadcast::with_capacity(nonzero_capacity(1));
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (commands, command_rx) = mpsc::channel(1);
        let (reads, read_rx) = mpsc::channel(1);
        let task = nervix_primitives::task::spawn(run_processor_node_runtime(
            ProcessorRuntimeContext::new(runtime.clone(), domain("default")),
            template,
            vec![(
                named("orders"),
                RelayRuntimeFanIn::new(input.new_receiver()),
            )],
            shutdown_rx,
            ProcessorNodeChannels {
                commands: command_rx,
                reads: read_rx,
                claim_reports: None,
            },
            Vec::new(),
            Duration::from_secs(3_600),
        ));
        Self {
            input,
            reads,
            shutdown,
            _commands: commands,
            task,
        }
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
            .send(ProcessorUnitRead::SelectStateBranches {
                selection: StateInspectionBranchSelection::All,
                response,
            })
            .await
            .expect("the unit takes reads");
        let selected = timeout(WAIT, answer)
            .await
            .expect("the unit answers a read")
            .expect("the unit keeps the read until it answers it")
            .expect("a unit without stored state has nothing to restore first");
        let mut keys = Vec::with_capacity(selected.branches.len());
        for branch in selected.branches {
            keys.push(branch.key);
        }
        keys
    }

    async fn stop(self) {
        self.shutdown.send_replace(true);
        timeout(WAIT, self.task)
            .await
            .expect("the unit stops")
            .expect("the unit's task joins");
    }
}

/// Settings under which no maintenance pass falls due while a test runs.
fn settings() -> RuntimeSettings {
    RuntimeSettings::resolve(Some(Duration::from_secs(3_600)), None)
        .expect("the runtime settings declare no validation")
}

/// Settings under which a partition looks for expired branches every `scan`.
fn settings_scanning_every(scan: Duration) -> RuntimeSettings {
    let mut settings = settings();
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
    let outcome = timeout(WAIT, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let AckProgress::Complete(outcome) = told.wait_for_progress().await {
                return outcome;
            }
        }
    })
    .await
    .expect("the end of the move wakes the waiting batch");
    assert_eq!(outcome, AckOutcome::Ack, "the batch passes the unit");
    assert_eq!(unit.branches().await, [Some(acme.clone())]);
    let recorded = Registry::of(&partition).await;
    assert!(
        recorded.names(&acme) && recorded.branches != copied.branches,
        "the owner that stays records the batch's activity: {recorded:?}"
    );
    unit.stop().await;
}

/// While a count change moves keys between partitions, a partition that is itself on its way to
/// another node takes no key over: its next owner would not know the key, and the partition that
/// held it would already have forgotten it.
#[nervix_primitives::test]
async fn a_partition_takes_no_key_over_once_its_registry_was_copied_for_a_move() {
    let moved = MovedKey::of_the_growth();
    let planned = PlannedMove::of(
        Declaration::of(Partitions::FourGrownFromTwo),
        moved.claimant,
    )
    .await;
    let holder = planned.partition(moved.holder);
    let claimant = planned.partition(moved.claimant);
    let incarnation = holder.place(&moved.key, at(1)).await;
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
    assert_eq!(claimed, incarnation, "a claimed key keeps its branch");
    assert!(Registry::of(&claimant).await.names(&moved.key));
    assert!(!Registry::of(&holder).await.names(&moved.key));
}

/// The copy waits for the decision its owner is making, so a key that is being taken over when the
/// move asks for the copy is in it.
#[nervix_primitives::test]
async fn a_key_that_is_being_taken_over_when_the_copy_is_asked_for_is_in_it() {
    let moved = MovedKey::of_the_growth();
    let planned = PlannedMove::of(
        Declaration::of(Partitions::FourGrownFromTwo),
        moved.claimant,
    )
    .await;
    let holder = planned.partition(moved.holder);
    let incarnation = holder.place(&moved.key, at(1)).await;

    let deciding = holder.service.owner.lock().await;
    let mut placing = pin!(planned.place(&moved.key, at(2)));
    assert!(
        poll!(placing.as_mut()).is_pending(),
        "the partition asks for the key and waits for its holder"
    );
    let mut copying = pin!(planned.copy());
    assert!(
        poll!(copying.as_mut()).is_pending(),
        "the copy waits for the partition's decision"
    );
    drop(deciding);

    let (placed, copied) = timeout(WAIT, join(placing, copying))
        .await
        .expect("the copy follows the decision");
    assert_eq!(
        placed.expect("the partition takes the key over"),
        incarnation,
        "a claimed key keeps its branch"
    );
    assert!(
        copied.names(&moved.key),
        "the copy misses the key: {copied:?}"
    );
}

/// A partition that is on its way to another node gives no key to another partition: its next owner
/// would start with the key again, although the other partition has it.
#[nervix_primitives::test]
async fn a_partition_releases_no_key_once_its_registry_was_copied_for_a_move() {
    let moved = MovedKey::of_the_growth();
    let planned =
        PlannedMove::of(Declaration::of(Partitions::FourGrownFromTwo), moved.holder).await;
    let holder = planned.partition(moved.holder);
    holder.place(&moved.key, at(1)).await;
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
        matches!(released, Ok(PartitionClaimOutcome::Released(_))),
        "the owner that stays releases the key: {released:?}"
    );
}

/// The last step of a claim deletes the key at the partition that held it. Done after the copy, it
/// would come back with the partition's next owner.
#[nervix_primitives::test]
async fn a_partition_forgets_no_key_once_its_registry_was_copied_for_a_move() {
    let moved = MovedKey::of_the_growth();
    let planned =
        PlannedMove::of(Declaration::of(Partitions::FourGrownFromTwo), moved.holder).await;
    let holder = planned.partition(moved.holder);
    holder.place(&moved.key, at(1)).await;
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
        matches!(forgotten, Ok(PartitionClaimOutcome::Forgotten)),
        "the owner that stays forgets the key: {forgotten:?}"
    );
    assert!(!Registry::of(&holder).await.names(&moved.key));
}

/// A claim can wait for the owner's lock while the node installs a schedule that gives the
/// partition away. The owner it then reaches no longer speaks for the partition.
#[nervix_primitives::test]
async fn a_claim_changes_nothing_at_an_owner_that_was_replaced_while_it_waited() {
    let moved = MovedKey::of_the_growth();
    let planned =
        PlannedMove::of(Declaration::of(Partitions::FourGrownFromTwo), moved.holder).await;
    let replaced = planned.partition(moved.holder);
    replaced.place(&moved.key, at(1)).await;
    let decided = Registry::of(&replaced).await;

    let mut claiming = pin!(planned.claim(&moved, PartitionClaimStep::Release));
    let deciding = replaced.service.owner.lock().await;
    assert!(
        poll!(claiming.as_mut()).is_pending(),
        "the claim waits for the owner"
    );
    let next = ParametrizerPartitionService::new(
        planned.subject(moved.holder),
        None,
        named("node-2"),
        replaced.service.partitioning,
        planned.runtime.next_branch_place_request(),
        replaced.service.freeze.clone(),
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
    let next = ParametrizerPartitionService::new(
        planned.subject(planned.moving),
        Some(ParametrizerPartition::new(
            planned.subject(planned.moving),
            nonzero_capacity(1),
            WAIT,
            Vec::new(),
            BranchRegistry::new(),
        )),
        named("node-1"),
        replaced.service.partitioning,
        planned.runtime.next_branch_place_request(),
        replaced.service.freeze.clone(),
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
