//! How a processor unit settles an installed claim, once a stored lifecycle names its key.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the order an installed claim follows (the branch begins, a stored lifecycle
//!   names its key, the key's input runs, its holder is asked to forget it), of who waits for the
//!   partition's owner from the claim on, of what the unit's stop, handoff and drop do with a claim
//!   that still waits, of the input it refuses once a node that a claim needs is lost, of the
//!   forgets a restored unit still owes, and of the keys a restored unit leaves out because it gave
//!   them away; and the partitioned window unit, driven or running, that the tests of a holder's
//!   forgets and of outdated copies share.
//! - **Depends on.** The window fixture of the processor restore tests, the production partition
//!   moves and supervisor loop, and the runtime's executor fixtures.
//! - **Must not know.** How a holder releases or forgets a key, or how state travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU16};

use error_stack::Report;
use futures_util::FutureExt as _;
use nervix_branches::{ClaimOrigin, KeyHold, StateOrigin};
use nervix_interconnect::{
    PartitionClaimOutcome, PartitionReleaseTime, RemoteOperationFailure,
    state_change::{HolderVisit, VisitedKey},
};
use nervix_models::{
    DomainStatus, KeyVisit, ParametrizerPartitionEpoch, ParametrizerPartitions,
    PartitionEpochNumber, ResolvedParametrization, ResolvedParametrizerPartitions, ScheduledDomain,
    UnitPartitionCounts,
};

use super::*;
use crate::runtime::{
    ExecutionRevision,
    branch_listing::ListConfirmation,
    branch_lru_state::{BranchLruSnapshotError, StoredLifecycle},
    branch_runtime::persist_branch_lru_snapshot,
    claimed_lifecycle::{ClaimedLifecycleSave, LifecycleSaveEnd},
    lost_owners::LOST_OWNER_REFUSAL,
    partition_claims::{
        CatalogedKey, ForgetPage, LocatedKey, PartitionClaimError, ReadCatalog,
        UnitPartitionTransition,
    },
    partition_holdings::HolderReply,
    processor_branch_task::UnitRelays,
    processor_partition_moves::{
        ClaimProgressOutcome, HolderKeyRequest, HolderStep, KeyAdmission, ProcessorBranchSlot,
    },
    report_observer::ReportLogObserver,
    state_change::{
        lookup::{BranchLookup, StateKeeper as _, StatePlace, UnitBranch, UnitBranches},
        moves::{RangeVisits, VisitedKeys},
    },
    test_fixtures::{
        FreezingMove, TestUnitFreeze, holder_start, install_test_domain_revision,
        install_test_domain_status, place_test_units, small_quiesce_executor,
        test_execution_revision,
    },
};

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_forget_confirmation_tests.rs"]
mod forget_confirmation;
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_replica_confirmation_tests.rs"]
mod replica_confirmation;

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_outdated_copy_tests.rs"]
mod outdated_copies;

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_list_revision_tests.rs"]
mod list_revisions;

/// The unit whose claims the tests follow.
const CLAIMANT: Unit = Unit::partition(5);

/// The unit four partitions placed `beta`, `gamma` and `zeta` in. The claimant takes `beta` and
/// `zeta` from it, and `gamma` stays there.
const HOLDER: Unit = Unit::partition(1);

/// How many partitions the parametrizer had before its count changed.
const FORMER_PARTITIONS: NonZeroU16 = nonzero_ext::nonzero!(4u16);

/// How many partitions the parametrizer has now.
const PARTITIONS: NonZeroU16 = nonzero_ext::nonzero!(8u16);

/// A lifecycle snapshot interval no test reaches, so only a claim's own save stores the lifecycle.
const SNAPSHOTS_LATER: Duration = Duration::from_secs(3_600);

/// The key of one tenant's branch.
fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).expect("the fixture's branches have keys")
}

/// The catalog a claimant reads when its holder still names each of `keys`.
fn catalog_of(keys: &[&BranchKey]) -> ReadCatalog {
    ReadCatalog::naming(keys.iter().map(|key| CatalogedKey {
        key: (*key).clone(),
        holder: HOLDER,
    }))
}

/// The report of a claim that brought the state of `key`, whose branch goes on as the lifetime
/// `incarnation`.
fn installed_claim(key: &BranchKey, incarnation: u64) -> ClaimProgress {
    installed_claim_from(key, incarnation, LocatedKey::only_in(HOLDER))
}

/// The same report for a key whose state came from the newest of its `copies`.
fn installed_claim_from(key: &BranchKey, incarnation: u64, copies: LocatedKey) -> ClaimProgress {
    ClaimProgress::Claimed {
        key: key.clone(),
        result: Ok(ClaimedKey::Installed {
            origin: ClaimOrigin {
                holder: copies.holder,
                start: holder_start(1),
            },
            incarnation,
            last_activity: Timestamp::from_unix_nanos(1_000),
            claimed_copy: None,
            checkpoint: None,
        }),
        copies,
        offer: None,
    }
}

/// The counts of a unit that claims one key, whose input waits, and settled no claim before.
const ONE_CLAIM: UnitPartitionCounts = UnitPartitionCounts {
    held: 0,
    claiming: 1,
    waiting: 1,
    claimed: 0,
};

/// What a schedule says about the state of one unit of the fixture's processor: that it belongs to
/// `owners` since the owner history `history`.
fn unit_state_assignment(
    owners: Option<CheckpointOwners>,
    history: nervix_models::CheckpointLineage,
) -> ScheduledStateAssignment {
    ScheduledStateAssignment {
        identity: ScheduledStateIdentity {
            schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
            inferencer_model: None,
            wasm_state_generations: None,
        },
        checkpoint_owners: owners,
        checkpoint_lineage: history,
    }
}

impl OpenWindowFixture {
    /// Makes the fixture's processor the unit of `transition`.
    fn enter(&mut self, transition: &UnitPartitionTransition) {
        self.template.owner = NodeUnitRef::new(self.template.owner.node.clone(), transition.unit);
        self.template.partition_transition = Some(transition.clone());
    }

    /// Divides the relays the fixture's processor feeds by `partitioning`.
    fn divide_relays_by(&mut self, partitioning: RelayPartitioning) {
        for relay in self.template.relays.values_mut() {
            relay.services = Arc::new(relay.services.repartitioned(partitioning));
        }
    }
}

/// The names the store's lifecycle gives `keys`.
fn named_branches(keys: &[&BranchKey]) -> Option<BTreeSet<String>> {
    Some(keys.iter().map(|key| key.as_str().to_string()).collect())
}

/// The fixture's window processor as one unit of a parametrizer that grows from four partitions to
/// eight, on a node of its own: the claimant, unless a test asks for the holder. No other unit runs
/// here, so every request the claimant's claims send fails at once, and each test reports what a
/// holder would have answered.
struct RepartitionedUnit {
    fixture: OpenWindowFixture,
    transition: UnitPartitionTransition,
    executor: Executor,
    runtime: Runtime,
    domain: DomainName,
    _directory: tempfile::TempDir,
}

impl RepartitionedUnit {
    /// The claimant on a node that snapshots each lifecycle every `snapshot_interval`.
    fn new(snapshot_interval: Duration) -> Self {
        Self::on(single_worker_executor(), snapshot_interval)
    }

    /// The claimant on a node that admits its work through `executor`.
    fn on(executor: Executor, snapshot_interval: Duration) -> Self {
        Self::placed(CLAIMANT, executor, snapshot_interval)
    }

    /// The holder on a node that snapshots each lifecycle every `snapshot_interval`. As in every
    /// plan, the relays its processor feeds are divided by the count the unit runs with.
    fn holder(snapshot_interval: Duration) -> Self {
        let mut unit = Self::placed(HOLDER, single_worker_executor(), snapshot_interval);
        unit.fixture.divide_relays_by(unit.transition.current);
        unit
    }

    fn placed(unit: Unit, executor: Executor, snapshot_interval: Duration) -> Self {
        let mut fixture = OpenWindowFixture::new();
        let transition = UnitPartitionTransition {
            parametrizer: named::<ParametrizerName>("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
                PARTITIONS,
            )),
            previous: RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
                FORMER_PARTITIONS,
            )),
            holding: Default::default(),
            unit,
        };
        fixture.enter(&transition);

        let directory = tempfile::tempdir().expect("the state directory opens");
        let database = fjall::Database::builder(directory.path())
            .open()
            .expect("the state database opens");
        let environment = RuntimeEnvironment {
            db: Some(database),
            ..RuntimeEnvironment::transient(executor.clone())
        };
        let settings = RuntimeSettings::resolve(Some(snapshot_interval), None)
            .expect("the runtime settings declare no validation");
        let runtime = Runtime::with_environment(environment, settings)
            .expect("the runtime opens its state store");
        let domain = domain("restarted");
        install_unpaced_test_domain(&runtime, &domain);
        // The keyed input lies in branches of the unit's partition, whether or not the unit asks the
        // partition's owner about them.
        runtime.install_test_branch_partition_without_table(
            &domain,
            &transition.parametrizer,
            unit,
            named("node-1"),
        );
        // Every unit of the processor runs on this node, so each claim step finds the owner of the
        // unit it asks; with no interconnect here, the step then fails at once and reports it.
        let mut revision = test_execution_revision(&domain, Vec::new());
        place_test_units(
            &mut revision,
            &fixture.template.owner.node,
            (0..u32::from(PARTITIONS.get())).map(Unit::partition),
            &named("node-1"),
        );
        install_test_domain_revision(
            &runtime,
            &domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        runtime.publish_unit_state_assignment(
            DomainNodeUnitRef::new(fixture.template.owner.node.in_domain(&domain), unit),
            unit_state_assignment(None, nervix_models::CheckpointLineage::new(0)),
        );
        Self {
            fixture,
            transition,
            executor,
            runtime,
            domain,
            _directory: directory,
        }
    }

    /// Ends the unit's transition, as the control plane does once no unit holds a key the new
    /// count places in another one.
    fn end_transition(&mut self) {
        self.fixture.template.partition_transition = None;
    }

    /// Has an external producer place the keys, under both counts.
    fn inherit_partitions(&mut self) {
        let inherited = |count| {
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(count))
        };
        self.transition.current = inherited(PARTITIONS);
        self.transition.previous = inherited(FORMER_PARTITIONS);
        self.fixture.template.partition_transition = Some(self.transition.clone());
    }

    /// Has an external producer place the keys under both counts, with every partition's table
    /// owned on this node so lookups see them without waiting for remote tables.
    fn decide_inherited_partitions(&mut self) {
        self.inherit_partitions();
        for unit in self.transition.units() {
            self.runtime.install_test_owned_branch_partition_of_epoch(
                &self.domain,
                &self.transition.parametrizer,
                unit,
                self.transition.epoch,
                named("node-1"),
            );
        }
    }

    /// Has `unit` of the same processor run on this unit's node, where it takes what it is told
    /// through `commands`.
    fn run_beside(&self, unit: Unit, commands: mpsc::Sender<ProcessorNodeCommand>) {
        let node = self.fixture.template.owner.node.clone();
        let unit_ref = DomainNodeUnitRef::new(node.clone().in_domain(&self.domain), unit);
        let assigned = self
            .runtime
            .inner
            .state_replication_routing
            .assignment_for_unit(&unit_ref);
        let has_owners = match assigned {
            Some(slot) => slot
                .load_full()
                .is_some_and(|assignment| assignment.checkpoint_owners.is_some()),
            None => false,
        };
        if !has_owners {
            let local = named::<ClusterNodeName>("node-1");
            self.runtime.publish_unit_state_assignment(
                unit_ref,
                unit_state_assignment(
                    Some(CheckpointOwners {
                        primary: Some(local.clone()),
                        executors: BTreeSet::from([local]),
                        replicas: BTreeSet::new(),
                    }),
                    nervix_models::CheckpointLineage::new(0),
                ),
            );
        }
        self.runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .expect("the unit's node runs its domain")
            .node_tasks
            .insert(
                NodeUnitRef::new(node, unit),
                scheduled_unit_without_reads(commands, nervix_primitives::task::spawn(async {})),
            );
    }

    /// Begins the copy of the unit's node for the backup that paused the domain.
    fn begin_capture(&self) {
        install_test_domain_status(&self.runtime, &self.domain, DomainStatus::Paused);
        self.runtime
            .hold_domain_for_capture(&self.domain)
            .assured("the unit's node has the domain");
    }

    /// Ends the pause, as the backup does once every node ended its copy.
    fn resume(&self) {
        install_test_domain_status(&self.runtime, &self.domain, DomainStatus::Running);
    }

    /// The transition counts the unit publishes, once it published any.
    fn counts(&self) -> Option<UnitPartitionCounts> {
        let holdings = self.runtime.partition_transition_holdings(
            &self.domain,
            &self.transition.parametrizer,
            self.transition.epoch,
        );
        holdings.first().map(|holdings| holdings.counts)
    }

    fn stored(&self) -> Option<BTreeSet<String>> {
        stored_branches(&self.fixture, &self.runtime, &self.domain)
    }

    /// The lifecycle the unit's store holds, which the unit or a test has stored before.
    fn stored_list(&self) -> PersistedRuntimeStateEntry {
        self.runtime
            .stored_runtime_state_snapshot(&self.lifecycle_placement())
            .expect("the state store reads the lifecycle")
            .expect("the unit stored a lifecycle")
    }

    /// The partition transition in which the unit stored the lifecycle its store holds.
    fn stored_during(&self) -> Option<PartitionEpochNumber> {
        let stored = self.stored_list();
        StoredLifecycle::decode(&stored.payload)
            .expect("the stored lifecycle decodes")
            .transition
    }

    /// The revision of the lifecycle the unit's store holds.
    fn stored_revision(&self) -> Option<u64> {
        let stored = self
            .runtime
            .stored_runtime_state_snapshot(&self.lifecycle_placement())
            .expect("the state store reads the lifecycle")?;
        Some(stored.lsm)
    }

    /// The room left in the bulk class of the unit's node.
    fn free_bulk_bytes(&self) -> u64 {
        self.executor
            .data_memory()
            .available_bytes(nervix_execution::DataKind::Quiesce)
    }

    fn lifecycle_placement(&self) -> RuntimeStatePlacement {
        branch_lru_placement(&self.runtime, &self.domain, &self.fixture.template)
            .expect("the unit's lifecycle is placed")
    }

    /// Makes the unit's branches follow the partition their parametrizer's new count places them
    /// in, on a node no table of that partition has reached yet.
    fn follow_partition(&mut self) -> TestBranchPartition {
        self.follow_partition_of(named("node-1"))
    }

    /// The same for a partition that `owner` decides.
    fn follow_partition_of(&mut self, owner: ClusterNodeName) -> TestBranchPartition {
        self.route_by(self.current_revision());
        self.fixture.template.parametrizer = Some(self.transition.parametrizer.clone());
        let partition = self.runtime.install_test_branch_partition_of_epoch(
            &self.domain,
            &self.transition.parametrizer,
            self.transition.unit,
            self.transition.epoch,
            owner,
        );
        partition.enter_transition(&self.runtime, &self.transition);
        partition
    }

    /// The same on the node that decides that partition, which names no branch yet.
    fn decide_partition(&mut self) -> TestBranchPartition {
        self.route_by(self.current_revision());
        self.decide_own_partition()
    }

    /// The same as [`Self::decide_partition`] while an activation of the new count starts the unit:
    /// the node still routes by the revision of the previous count, whose partition names `key` as
    /// the lifetime `incarnation`.
    fn decide_partition_before_its_revision_is_published(
        &mut self,
        key: &BranchKey,
        incarnation: u64,
    ) -> TestBranchPartition {
        self.route_by(self.revision_with(FORMER_PARTITIONS, None));
        self.runtime.install_test_branch_partition(
            &self.domain,
            &self.transition.parametrizer,
            HOLDER,
            named("node-1"),
            [(key.clone(), incarnation)],
        );
        self.decide_own_partition()
    }

    /// Installs every other partition of the parametrizer in the epoch the unit runs in, each with a
    /// table of `owner` that names no branch.
    fn follow_other_partitions(
        &self,
        owner: &ClusterNodeName,
    ) -> BTreeMap<Unit, TestBranchPartition> {
        let mut others = BTreeMap::new();
        for unit in self.transition.units() {
            if unit == self.transition.unit {
                continue;
            }
            let partition = self.runtime.install_test_branch_partition_of_epoch(
                &self.domain,
                &self.transition.parametrizer,
                unit,
                self.transition.epoch,
                owner.clone(),
            );
            partition.replace(1, []);
            partition.enter_transition(&self.runtime, &self.transition);
            others.insert(unit, partition);
        }
        others
    }

    /// The same on the node that decides all of them.
    fn decide_other_partitions(&self) -> BTreeMap<Unit, TestBranchPartition> {
        let mut others = BTreeMap::new();
        for unit in self.transition.units() {
            if unit == self.transition.unit {
                continue;
            }
            let partition = self.runtime.install_test_owned_branch_partition_of_epoch(
                &self.domain,
                &self.transition.parametrizer,
                unit,
                self.transition.epoch,
                named("node-1"),
            );
            partition.enter_transition(&self.runtime, &self.transition);
            others.insert(unit, partition);
        }
        others
    }

    /// Installs the unit's partition in the epoch the unit runs in, on the node that decides it.
    fn decide_own_partition(&mut self) -> TestBranchPartition {
        self.fixture.template.parametrizer = Some(self.transition.parametrizer.clone());
        let partition = self.runtime.install_test_owned_branch_partition_of_epoch(
            &self.domain,
            &self.transition.parametrizer,
            self.transition.unit,
            self.transition.epoch,
            named("node-1"),
        );
        partition.enter_transition(&self.runtime, &self.transition);
        partition
    }

    /// Publishes `revision` as the one this node routes by.
    fn route_by(&self, revision: Arc<ExecutionRevision>) {
        install_test_domain_revision(
            &self.runtime,
            &self.domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
    }

    /// The revision of the unit's own count, in the epoch the unit runs in.
    fn current_revision(&self) -> Arc<ExecutionRevision> {
        let mut epoch = ParametrizerPartitionEpoch::changed(
            None,
            ResolvedParametrizerPartitions::Direct(FORMER_PARTITIONS),
            ResolvedParametrizerPartitions::Direct(PARTITIONS),
        );
        if self.fixture.template.partition_transition.is_none() {
            epoch = epoch.retired();
        }
        self.revision_with(PARTITIONS, Some(epoch))
    }

    /// The revision that has the unit's parametrizer with `partitions` partitions, in `epoch` once
    /// its count changed, and the processor's units on this node.
    fn revision_with(
        &self,
        partitions: NonZeroU16,
        epoch: Option<ParametrizerPartitionEpoch>,
    ) -> Arc<ExecutionRevision> {
        let parametrizer = self.transition.parametrizer.clone();
        let key_schema = nervix_models::CreateSchema {
            labels: Default::default(),
            name: named("tenant_key"),
            fields: vec![nervix_models::SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        };
        let declared = nervix_models::Model::Parametrizer(nervix_models::CreateParametrizer {
            labels: Default::default(),
            name: parametrizer.clone(),
            schema: key_schema.name.clone(),
            ttl: "1h".to_string(),
            partitions: ParametrizerPartitions::Direct(partitions),
            max_branches: nonzero_ext::nonzero!(1024u64),
        });
        let node = named::<nervix_models::ClusterNodeName>("node-1");
        // The parametrizer is scheduled as one unit per partition, each placed on this node.
        let declared = scheduled_model(declared)
            .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
                parametrizer.clone(),
                key_schema.clone(),
                ResolvedParametrizerPartitions::Direct(partitions),
            )))
            .placed_on(Some(node.clone()), vec![node.clone()]);
        let mut epochs = BTreeMap::new();
        if let Some(epoch) = epoch {
            epochs.insert(parametrizer, epoch);
        }
        let scheduled = ScheduledDomain::new(
            self.domain.clone(),
            vec![
                scheduled_model(nervix_models::Model::Schema(key_schema)),
                declared,
            ],
            Vec::new(),
        )
        .with_partition_epochs(epochs);
        let mut revision = ExecutionRevision::from_scheduled(&scheduled)
            .expect("the schedule of the parametrizer is complete");
        // The processor's units run where its parametrizer's do, on this node, so each claim step
        // finds the owner of the unit it asks. With no interconnect here, the step then fails at
        // once and reports it.
        place_test_units(
            &mut revision,
            &self.fixture.template.owner.node,
            (0..u32::from(PARTITIONS.get())).map(Unit::partition),
            &node,
        );
        revision
    }

    /// The relay the unit reads. The unit's tasks that start one after another read the same feed.
    fn feed(&self) -> ProcessorFeed {
        ProcessorFeed::divided(
            &self.runtime,
            &self.domain,
            &self.fixture.input_relay,
            4,
            self.transition.current,
        )
    }

    /// The parts of a unit that restored no branch, in the partition the unit follows.
    fn no_branches(&self) -> ProcessorParts {
        self.fixture.parts(&self.runtime, &self.domain)
    }

    /// Alias of [`Self::no_branches`] kept for sibling test modules.
    fn parts(&self) -> ProcessorParts {
        self.no_branches()
    }

    /// The branches a unit runs once its restore brought back `lifetimes`, each a key and the
    /// lifetime its list names.
    async fn restored_branches(&self, lifetimes: &[(&BranchKey, u64)]) -> ProcessorParts {
        let mut parts = self.no_branches();
        for (key, incarnation) in lifetimes {
            let branch = Some((*key).clone());
            let task = self
                .fixture
                .build_branch(
                    &self.runtime,
                    &self.domain,
                    &branch,
                    ProcessorBranchLifetime::Restored { claimed_copy: None },
                    *incarnation,
                )
                .await;
            parts.restored(
                branch,
                Timestamp::from_unix_nanos(1_000),
                *incarnation,
                ProcessorBranchSlot::Live(Box::new(task)),
            );
        }
        parts
    }

    /// Stores what the unit left behind as its node crashed: a list of revision 5 that names `key`
    /// as the lifetime 4, and the key's window with one row of latency 10. The unit stored the list
    /// in the partition transition it takes part in, so it had claimed the key by then.
    async fn store_crashed_unit(&self, key: &BranchKey) {
        let transition = self.fixture.template.partition_transition.as_ref();
        let transition = transition.map(|transition| transition.epoch);
        self.store_crashed_unit_during(transition, &[key]).await;
    }

    /// The same for a unit that had each of `keys` as it stored its list in `transition`, or
    /// outside any.
    async fn store_crashed_unit_during(
        &self,
        transition: Option<PartitionEpochNumber>,
        keys: &[&BranchKey],
    ) {
        let mut branches = Vec::with_capacity(keys.len());
        for key in keys {
            branches.push(OpenBranch {
                key: Some((*key).clone()),
                incarnation: 4,
                latency: 10,
            });
        }
        self.fixture
            .store_checkpoints_during(transition, &self.runtime, &self.domain, 5, &branches)
            .await;
    }

    /// Stores what the holder left behind as its node crashed after it gave `beta` away and before
    /// it stored its next list: a list of revision 5 that still names `beta`, as the lifetime 3,
    /// beside `gamma`, as the lifetime 4, with the window each of them had open.
    async fn store_crashed_holder(&self) {
        let branches = [
            OpenBranch {
                key: Some(tenant("beta")),
                incarnation: 3,
                latency: 10,
            },
            OpenBranch {
                key: Some(tenant("gamma")),
                incarnation: 4,
                latency: 20,
            },
        ];
        self.fixture
            .store_checkpoints(&self.runtime, &self.domain, 5, &branches)
            .await;
    }

    /// The unit, as its domain names it.
    fn moved_unit(&self) -> DomainNodeUnitRef {
        let owner = &self.fixture.template.owner;
        DomainNodeUnitRef::new(owner.node.in_domain(&self.domain), owner.unit)
    }

    /// Freezes the unit, as a planned move does while it captures the unit's branches.
    fn freeze(&self) -> TestUnitFreeze {
        TestUnitFreeze::of(&self.runtime, self.moved_unit())
    }

    /// Begins a planned move of the unit, which closes the relay the unit reads, or nothing while
    /// the unit or that relay still has work the move waits for.
    fn begin_planned_move(&self) -> Option<FreezingMove> {
        let closed = [self.fixture.input_relay.clone()];
        FreezingMove::begin_closing(&self.runtime, &self.moved_unit(), &closed)
    }

    /// Asks the unit, which `processor` runs, for one step of the claim of `key`, as the claimant's
    /// node does. `step` names the step around the unit's reply.
    async fn answer_claimant<T>(
        &self,
        processor: &RunningProcessor,
        key: &BranchKey,
        step: impl FnOnce(HolderReply<T>) -> HolderStep,
    ) -> Result<T, RemoteOperationFailure> {
        let (reply, answer) = HolderReply::channel();
        let request = HolderKeyRequest {
            epoch: self.transition.epoch,
            claimant: CLAIMANT,
            key: Some(key.clone()),
            step: step(reply),
        };
        processor
            .commands
            .send(ProcessorNodeCommand::PartitionKey(request))
            .await
            .expect("the unit takes the step");
        timeout(WAIT, answer)
            .await
            .expect("the unit answers the step")
            .expect("the unit keeps the step's response")
    }

    /// Waits until the unit publishes `counts`.
    async fn until_counts(&self, counts: UnitPartitionCounts) {
        timeout(WAIT, async {
            while self.counts() != Some(counts) {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the unit publishes the expected counts");
    }

    /// Starts the unit's task over `input`, and waits until it began its moves.
    async fn start(&self, input: &ProcessorFeed) -> RunningProcessor {
        let processor = self
            .fixture
            .start_in_transition(&self.runtime, &self.domain, input);
        timeout(WAIT, async {
            while self.counts().is_none() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the unit publishes its holdings once it restored its branches");
        processor
    }

    /// Puts one row of `key` into the relay the unit reads and returns how its acknowledgement will
    /// end.
    async fn send(&self, input: &ProcessorFeed, key: &BranchKey, latency: i64) -> AckCompletion {
        let (acks, completion) = AckSet::root();
        input
            .publish(self.fixture.input_batch(&Some(key.clone()), latency, acks))
            .await;
        completion
    }

    /// Why a claim step ended whose node waited for another one that is gone for good.
    fn lost_owner(&self) -> Report<PartitionClaimError> {
        Report::new(PartitionClaimError::OwnerLost {
            entity: self.fixture.template.owner.node.clone(),
        })
    }

    /// Waits until the window of `key`, whose branch goes on as the claimed lifetime 4, holds rows
    /// of `latencies` in that order.
    async fn until_window_holds(&self, key: &BranchKey, latencies: &[i64]) {
        let expected = Some(latencies.to_vec());
        let branch = Some(key.clone());
        timeout(WAIT, async {
            loop {
                let published = self
                    .fixture
                    .published_latencies(&self.runtime, &self.domain, &branch, 4)
                    .await;
                if published == expected {
                    return;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the claimed key's window holds its input in arrival order");
    }

    /// Brings the unit's task to the point where the claim of `key` installed its branch and waits
    /// for a stored lifecycle, whose save waits for room in the held bulk class. The key's input
    /// waits in its relay since before.
    async fn install_while_its_save_waits(
        &self,
        processor: &RunningProcessor,
        key: &BranchKey,
    ) -> HeldQuiesceMemory {
        // Nothing was stored for the key, so its branch installs without room in the bulk class.
        let held = HeldQuiesceMemory::hold(&self.executor);
        report(processor, installed_claim(key, 4)).await;
        // The save of the lifecycle that names the claimed key waits for its room.
        held.until_it_has_a_waiter().await;
        let branches = processor
            .inspected_branches()
            .await
            .expect("a unit whose claim waits for a stored lifecycle names its branches");
        assert!(
            branches.contains(&Some(key.clone())),
            "the claim installed its key's branch, found {branches:?}"
        );
        held
    }
}

/// Hands the unit's task the catalog that names each of `keys`, once the task has looked at every
/// input that waited before.
async fn report_catalog(processor: &RunningProcessor, keys: &[&BranchKey]) {
    // A checkpoint answers only after that look.
    processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    report(processor, ClaimProgress::CatalogRead(Ok(catalog_of(keys)))).await;
}

/// Asks the unit's task for the branch of `key`, as a statement that changes the unit's state does
/// once it heard from the holder that the key left it.
async fn seek(
    processor: &RunningProcessor,
    key: &BranchKey,
) -> oneshot::Receiver<Vec<StatePlace<UnitBranch>>> {
    let left = RangeVisits::of(&[HolderVisit {
        holder: HOLDER,
        start: holder_start(1),
        keys: vec![VisitedKey {
            position: nervix_models::BranchKeyPosition::new(Vec::new()),
            fingerprint: key.fingerprint(),
            visit: KeyVisit::Left,
        }],
    }]);
    let (response, found) = oneshot::channel();
    let lookup = BranchLookup::new(
        VisitedKeys::Placed(Arc::new(left)),
        [Some(key.clone())],
        response,
    );
    processor
        .reads
        .send(ProcessorUnitRead::LocateBranches(lookup))
        .await
        .expect("the unit takes the lookup");
    found
}

/// Asserts that an input goes back to its source for `reason`, although it waited for its key.
async fn assert_refused(completion: AckCompletion, reason: &str) {
    assert_eq!(
        ack_outcome(completion).await,
        AckOutcome::NoAck(reason.to_string())
    );
}

/// Asserts that the unit drops a statement's question without an answer, while it runs on.
async fn assert_unanswered(question: oneshot::Receiver<Vec<StatePlace<UnitBranch>>>) {
    let answer = timeout(WAIT, question)
        .await
        .expect("the unit drops the question of a claim it gave up");
    assert!(
        answer.is_err(),
        "the unit cannot tell where the state of the key is"
    );
}

/// Reports `progress` to the unit's task, as one of its claim tasks does.
async fn report(processor: &RunningProcessor, progress: ClaimProgress) {
    processor
        .commands
        .send(ProcessorNodeCommand::PartitionClaim(progress))
        .await
        .expect("the unit takes the report");
}

/// The claims of a unit whose loop the test runs itself, one step at a time.
struct DrivenClaims<'unit> {
    unit: &'unit RepartitionedUnit,
    context: ProcessorRuntimeContext,
    template: Arc<BranchTemplate>,
    parts: ProcessorParts,
    moves: ProcessorPartitionMoves,
    save: ClaimedLifecycleSave,
    /// Whether the partition's owner confirmed the table that decides about `parts`.
    confirmation: ListConfirmation,
    /// What the unit's claim tasks report.
    reports: mpsc::Receiver<ProcessorNodeCommand>,
}

impl<'unit> DrivenClaims<'unit> {
    /// Begins the moves of `unit` once its restore installed `parts`.
    fn begin(unit: &'unit RepartitionedUnit, mut parts: ProcessorParts) -> Self {
        let template = Arc::new(unit.fixture.template.clone());
        let (commands, reports) = mpsc::channel(8);
        let moves = ProcessorPartitionMoves::begin(
            &unit.runtime,
            &unit.domain,
            &template,
            unit.transition.clone(),
            &mut parts,
            commands,
            4,
        );
        Self {
            unit,
            context: ProcessorRuntimeContext::new(unit.runtime.clone(), unit.domain.clone()),
            template,
            parts,
            moves,
            save: ClaimedLifecycleSave::default(),
            confirmation: ListConfirmation::without_restored_branches(),
            reports,
        }
    }

    /// Has the unit look at the input of `key`, and says whether the input runs now. Input that
    /// waits stays in its relay, and the unit finds or claims its key.
    fn runs(&mut self, key: &BranchKey) -> bool {
        let admission = self.moves.admit(
            &self.unit.runtime,
            &self.unit.domain,
            &self.template,
            &self.parts,
            &Some(key.clone()),
        );
        match admission {
            KeyAdmission::Here => true,
            KeyAdmission::Awaited => false,
            KeyAdmission::Later => {
                panic!("the test claims no more keys at once than its unit may")
            }
        }
    }

    fn progress(&mut self, progress: ClaimProgress) -> ClaimProgressOutcome {
        self.moves.progress(
            &self.context,
            &self.template,
            &mut self.parts,
            &self.confirmation,
            progress,
        )
    }

    /// Where the branch of `key` came from, as the unit tells a statement, while it has the branch
    /// and nothing moves it.
    fn origin_of(&mut self, key: &BranchKey) -> Option<StateOrigin> {
        let branches = UnitBranches {
            runtime: &self.unit.runtime,
            domain: &self.unit.domain,
            template: &self.template,
            parts: &self.parts,
            restoring: false,
            building: None,
            confirmation: &self.confirmation,
            moves: Some(&mut self.moves),
        };
        match branches.hold(&Some(key.clone())) {
            KeyHold::Held { origin, .. } => Some(origin),
            KeyHold::Moving | KeyHold::GivenAway | KeyHold::NotHeld => None,
        }
    }

    /// Installs the branch the claim of `key`, which the catalog named, brings as the lifetime
    /// `incarnation`. Nothing of the key runs with the install.
    async fn install(&mut self, key: &BranchKey, incarnation: u64) {
        self.install_from(key, incarnation, LocatedKey::only_in(HOLDER))
            .await;
    }

    /// The same for a claim that brings the newest of the `copies` of `key`.
    async fn install_from(&mut self, key: &BranchKey, incarnation: u64, copies: LocatedKey) {
        self.install_reported(key, installed_claim_from(key, incarnation, copies))
            .await;
    }

    /// Installs the branch of `key` that `report` brings, as [`Self::install`] does.
    async fn install_reported(&mut self, key: &BranchKey, report: ClaimProgress) {
        let outcome = self.progress(report);
        assert!(outcome.refused.is_none());
        let Some(install) = outcome.install else {
            panic!("a claim that brought its key's state asks for the key's branch");
        };
        let built = install.begin(&self.context, &self.template).outcome().await;
        self.moves.finish_install(
            &self.context,
            &self.template,
            &mut self.parts,
            install,
            built,
        );
        assert!(self.parts.contains_key(&Some(key.clone())));
        assert!(
            !self.runs(key),
            "no input of the key runs before a stored lifecycle names it"
        );
    }

    /// Starts the save the installed claims wait for, as each pass of the unit's loop does.
    fn store_owed(&mut self) {
        self.moves
            .store_owed_lifecycle(&mut self.save, &self.context, &self.template, &self.parts);
    }

    /// Settles what the unit owes for the keys it restored, as the unit's loop does whenever it
    /// compared its branches with its partition's table.
    fn settle_owed(&mut self) {
        self.moves.settle_owed_forgets(
            &self.unit.runtime,
            &self.unit.domain,
            &mut self.parts,
            &self.confirmation,
        );
    }

    /// Takes the end of the running save.
    async fn saved(&mut self) {
        let saved = timeout(WAIT, self.save.until_ended())
            .await
            .expect("the save ends");
        assert!(
            matches!(saved, Some(LifecycleSaveEnd::Stored { .. })),
            "the save stores the lifecycle, found {saved:?}"
        );
        let snapshot_due =
            self.moves
                .lifecycle_saved(&self.unit.runtime, &self.unit.domain, saved, &self.parts);
        assert!(!snapshot_due, "a stored lifecycle asks for no snapshot");
    }

    /// Tells the unit that its node stored its lifecycle at `revision` and has the unit's replicas
    /// offered it, as each pass of the unit's loop does.
    fn observe_stored(&mut self, revision: u64) {
        self.moves.observe_offered_lifecycle(
            &self.unit.runtime,
            &self.unit.domain,
            revision,
            &self.parts,
        );
    }

    /// The report that a read of the unit's catalog failed, as each one does on a node no holder
    /// answers on.
    async fn failed_catalog_read(&mut self) -> ClaimProgress {
        let report = timeout(WAIT, self.reports.recv())
            .await
            .expect("a unit that may owe a holder a forget reads its catalog without input");
        let Some(ProcessorNodeCommand::PartitionClaim(failed @ ClaimProgress::CatalogRead(Err(_)))) =
            report
        else {
            panic!("the read of a catalog no holder answers reports its failure");
        };
        failed
    }

    /// The next report that a stored lifecycle names a key, or that a holder was asked to forget
    /// one. The catalog reads and claims of the test's node fail, and it skips their reports.
    async fn next_settlement(&mut self) -> ClaimProgress {
        timeout(WAIT, async {
            loop {
                let Some(ProcessorNodeCommand::PartitionClaim(progress)) =
                    self.reports.recv().await
                else {
                    panic!("the unit's claim tasks report their progress");
                };
                if let ClaimProgress::Recorded { .. } | ClaimProgress::Forgotten { .. } = progress {
                    return progress;
                }
            }
        })
        .await
        .expect("the claim goes on")
    }

    /// Takes what the unit's claim tasks reported so far, none of which may settle a claim or ask
    /// a holder to forget a key. A task that waits for nothing reports within the pause.
    async fn assert_unsettled(&mut self) {
        sleep(Duration::from_millis(50)).await;
        while let Some(Some(report)) = self.reports.recv().now_or_never() {
            assert!(
                !matches!(
                    report,
                    ProcessorNodeCommand::PartitionClaim(
                        ClaimProgress::Recorded { .. } | ClaimProgress::Forgotten { .. }
                    )
                ),
                "no claim may settle and no holder may be asked yet"
            );
        }
    }

    /// Waits until a stored lifecycle names `expected`, and settles its claim, so the key's input
    /// runs from then on.
    async fn settle(&mut self, expected: &BranchKey) {
        let recorded = self.next_settlement().await;
        assert!(
            matches!(
                &recorded,
                ClaimProgress::Recorded { key, copies, .. }
                    if key == expected && *copies == LocatedKey::only_in(HOLDER)
            ),
            "the holder of a key is asked to forget it only once a stored lifecycle names the key"
        );
        self.progress(recorded);
        assert!(self.runs(expected), "the settled key's input runs");
    }

    /// Waits until the holder of `expected` was asked to forget it and no other key, which fails
    /// on a node without one. What a restored unit owes a holder it asks for in one request, so a
    /// key this one does not name is a key the unit owes nothing for.
    async fn asked_to_forget(&mut self, expected: &BranchKey) {
        let forgotten = self.next_settlement().await;
        assert!(
            matches!(
                &forgotten,
                ClaimProgress::Forgotten { page, result: Err(_) }
                    if *page == ForgetPage::of(expected, HOLDER)
            ),
            "the key's holder is asked to forget it alone"
        );
    }
}

/// A claim whose branch runs here still waits until a stored lifecycle names its key. Until then
/// the key's input waits as well, and the key's holder keeps its state.
#[nervix_primitives::test]
async fn an_installed_claim_settles_only_once_a_stored_lifecycle_names_its_key() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&unit, unit.no_branches());
    let beta = tenant("beta");
    assert!(!claims.runs(&beta));
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    claims.install(&beta, 4).await;
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts {
            held: 0,
            claiming: 1,
            waiting: 1,
            claimed: 0,
        })
    );
    claims.assert_unsettled().await;
    assert_eq!(unit.stored(), None);

    claims.store_owed();
    claims.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    claims.settle(&beta).await;
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts {
            held: 0,
            claiming: 0,
            waiting: 0,
            claimed: 1,
        })
    );
    claims.asked_to_forget(&beta).await;
    claims.store_owed();
    assert!(!claims.save.runs(), "no claim waits for another save");
}

/// The unit's partition took a branch over while this node was out of reach of its owner, so no
/// table here tells of it. Once the holder gave the branch up, this unit alone has its state. So
/// from before the unit asks for it, nobody on the node lists the unit's branches until the node
/// has looked for the branch in every partition it can be in.
#[nervix_primitives::test]
async fn nobody_lists_branches_once_the_unit_claims_one_that_no_table_tells_of() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let partition = unit.follow_partition_of(named("node-2"));
    partition.replace(1, []);
    let others = unit.follow_other_partitions(&named("node-2"));
    let lists = || {
        unit.runtime
            .settled_branch_table(&unit.domain, &unit.transition.parametrizer, CLAIMANT)
            .is_ok()
    };
    let mut claims = DrivenClaims::begin(&unit, unit.parts());
    let beta = tenant("beta");
    assert!(!claims.runs(&beta));
    assert!(lists(), "the unit has yet to find out who has the branch");

    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    timeout(WAIT, async {
        while lists() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the unit asks the holder for the branch");
    let present = [(beta.clone(), 4)];
    partition.receive_complete_table(2, present.clone()).await;
    assert!(
        !lists(),
        "the branch could have left another partition since"
    );

    let listing = unit.runtime.until_branch_table_settles(
        &unit.domain,
        &unit.transition.parametrizer,
        CLAIMANT,
    );
    let mut listing = std::pin::pin!(listing);
    let table = timeout(WAIT, async {
        loop {
            if let Some(table) = listing.as_mut().now_or_never() {
                break table;
            }
            // Each owner answers as often as the node asks it.
            nervix_primitives::task::yield_now().await;
            partition.receive_complete_table(2, present.clone()).await;
            for other in others.values() {
                other.receive_complete_table(1, []).await;
            }
        }
    })
    .await
    .expect("the owners answer")
    .expect("the node keeps its service of the partition");
    assert!(table.entry(&beta).is_some());
    assert!(lists());
}

/// The claims that installed before a save started share it. One that installs while it runs waits
/// for the next, which starts once the first has ended.
#[nervix_primitives::test]
async fn a_claim_that_installs_while_a_save_runs_waits_for_the_next_one() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&unit, unit.no_branches());
    let beta = tenant("beta");
    let zeta = tenant("zeta");
    let upsilon = tenant("upsilon");
    for key in [&beta, &zeta, &upsilon] {
        assert!(!claims.runs(key));
    }
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[
        &beta, &zeta, &upsilon,
    ]))));
    claims.install(&beta, 4).await;
    claims.install(&zeta, 6).await;
    claims.store_owed();
    claims.install(&upsilon, 2).await;
    claims.store_owed();
    claims.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&beta, &zeta]));
    for _ in 0..2 {
        // The waits of the two claims report in any order.
        let recorded = claims.next_settlement().await;
        assert!(
            matches!(
                &recorded,
                ClaimProgress::Recorded { key, .. } if key == &beta || key == &zeta
            ),
            "only the claims the stored lifecycle names settle"
        );
    }

    claims.store_owed();
    assert!(claims.save.runs(), "the later claim asks for a save itself");
    claims.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&beta, &zeta, &upsilon]));
    claims.settle(&upsilon).await;
}

/// A save that failed is not repeated, at once or by a timer: its claim waits until the unit's own
/// snapshot stores the lifecycle, in that snapshot's own time.
#[nervix_primitives::test]
async fn a_claim_whose_save_failed_waits_for_the_units_own_snapshot() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&unit, unit.no_branches());
    let beta = tenant("beta");
    assert!(!claims.runs(&beta));
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    claims.install(&beta, 4).await;
    claims.store_owed();
    assert!(claims.save.runs());
    // The save ends before it has begun to write, and the unit learns that it failed.
    claims.save = ClaimedLifecycleSave::default();
    let snapshot_due = claims.moves.lifecycle_saved(
        &unit.runtime,
        &unit.domain,
        Some(LifecycleSaveEnd::Failed(Report::new(
            BranchLruSnapshotError::Persist { lsm: 1 },
        ))),
        &claims.parts,
    );
    assert!(!snapshot_due, "the unit's snapshot comes in its own time");
    claims.store_owed();
    assert!(!claims.save.runs(), "the failed save is not repeated");
    claims.assert_unsettled().await;
    assert_eq!(unit.stored(), None);

    let mut persisted = 0;
    persist_branch_lru_snapshot(
        &unit.runtime,
        &unit.domain,
        &claims.template,
        &claims.parts,
        &mut persisted,
    )
    .expect("the unit's own snapshot stores the lifecycle");
    claims.observe_stored(persisted);
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    claims.settle(&beta).await;
}

/// A unit that ended after a stored lifecycle named a claimed key, and before the key's holder was
/// told to forget it, restores the key. It then reads its catalog without waiting for input and,
/// once it stored a lifecycle itself, tells every holder that still names one of its keys to forget
/// it. A key it does not hold is claimed as ever, when its first input asks for it.
#[nervix_primitives::test]
async fn a_restored_unit_tells_the_holders_that_still_name_its_keys_to_forget_them() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let zeta = tenant("zeta");
    let partition = unit.follow_partition();
    partition.replace(1, [(beta.clone(), 4)]);
    let parts = unit.restored_branches(&[(&beta, 4)]).await;
    let mut claims = DrivenClaims::begin(&unit, parts);
    // This node has no interconnect, so the read the unit started itself fails at once and reports
    // it.
    claims.failed_catalog_read().await;

    let outcome = claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta, &zeta]))));
    assert!(outcome.install.is_none() && outcome.refused.is_none());
    assert_eq!(unit.stored(), None, "the unit stored no lifecycle yet");
    claims.store_owed();
    claims.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    claims.asked_to_forget(&beta).await;
    claims.settle_owed();
    claims.store_owed();
    assert!(
        !claims.save.runs(),
        "a key whose holder was asked is settled"
    );
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts::default()),
        "a key without input is not claimed"
    );
    assert!(claims.runs(&beta), "the restored key's input runs at once");
    assert!(!claims.runs(&zeta));
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts {
            held: 0,
            claiming: 1,
            waiting: 1,
            claimed: 0,
        })
    );
}

/// The branch of a key can end while the node of the unit that claimed it is down. No partition
/// names the copy the unit brings back then. The unit leaves the key's holder alone and claims the
/// key from it when input asks for the key, as it claims any other.
#[nervix_primitives::test]
async fn a_restored_unit_leaves_a_key_no_partition_names_with_its_holder() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let [ended, claimed] = ["beta", "zeta"].map(tenant);
    let partition = unit.follow_partition();
    partition.replace(1, [(claimed.clone(), 6)]);
    let _others = unit.follow_other_partitions(&named("node-1"));
    let parts = unit.restored_branches(&[(&ended, 4), (&claimed, 6)]).await;
    let mut claims = DrivenClaims::begin(&unit, parts);

    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[
        &ended, &claimed,
    ]))));
    claims.store_owed();
    claims.saved().await;
    claims.asked_to_forget(&claimed).await;
    assert!(
        !claims.moves.may_owe_forgets(),
        "every key the unit restored is decided"
    );

    // The unit's loop ends the copy.
    claims.parts.remove(&Some(ended.clone()));
    assert!(!claims.runs(&ended));
    assert_eq!(unit.counts(), Some(ONE_CLAIM));
}

/// The owner that took a key over can be lost for good before any replica of its list has the key.
/// The list of the partition's next owner lacks the key then, and the former partition's still
/// names it. A unit that comes back meanwhile had claimed the key all the same, so it owes the
/// key's holder a forget. It decides that once it knows the former partition's list.
#[nervix_primitives::test]
async fn a_restored_unit_has_a_key_forgotten_that_only_its_former_partition_names() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let partition = unit.follow_partition();
    partition.replace(1, []);
    let parts = unit.restored_branches(&[(&beta, 4)]).await;
    let mut claims = DrivenClaims::begin(&unit, parts);
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    assert!(
        claims.moves.may_owe_forgets(),
        "this node does not know yet what the key's former partition names"
    );
    claims.store_owed();
    assert!(!claims.save.runs(), "no holder is to be told anything yet");

    let others = unit.follow_other_partitions(&named("node-1"));
    others[&HOLDER].replace(2, [(beta.clone(), 4)]);
    claims.settle_owed();
    assert!(!claims.moves.may_owe_forgets());
    claims.store_owed();
    claims.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    claims.asked_to_forget(&beta).await;
}

/// Settling what a unit claimed before it restarted passes over a claim in flight, which settles
/// with its holder itself: the holder keeps its copy until the claim's own input has run.
#[nervix_primitives::test]
async fn a_restored_unit_leaves_a_claim_in_flight_to_settle_with_its_holder_itself() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let [in_flight, restored] = ["beta", "zeta"].map(tenant);
    let partition = unit.follow_partition();
    let parts = unit.restored_branches(&[(&restored, 4)]).await;
    let mut claims = DrivenClaims::begin(&unit, parts);
    assert!(!claims.runs(&in_flight));
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[
        &in_flight, &restored,
    ]))));
    claims.install(&in_flight, 6).await;
    // The table arrives while the installed claim waits for its lifecycle, and names both keys.
    partition.replace(1, [(in_flight.clone(), 6), (restored.clone(), 4)]);
    claims.settle_owed();
    claims.store_owed();
    claims.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&in_flight, &restored]));

    // One stored lifecycle ends both waits, whose tasks report in any order.
    let mut settled = None;
    let mut asked = false;
    for _ in 0..2 {
        match claims.next_settlement().await {
            recorded @ ClaimProgress::Recorded { .. } if matches!(&recorded, ClaimProgress::Recorded { key, .. } if *key == in_flight) =>
            {
                settled = Some(recorded);
            }
            ClaimProgress::Forgotten { page, .. } if page == ForgetPage::of(&restored, HOLDER) => {
                asked = true;
            }
            _ => panic!("the holder of a key in flight is asked only once its input ran"),
        }
    }
    assert!(asked, "the restored key's holder is asked to forget it");
    let settled = settled.expect("the installed claim learns that its lifecycle is stored");
    claims.progress(settled);
    assert!(claims.runs(&in_flight), "the settled key's input runs");
    claims.asked_to_forget(&in_flight).await;
}

/// A backup pauses the domain and has every node copy its state, each in its own time. A key whose
/// claim settled after the claimant's node began its copy can be missing there, so the holder keeps
/// the key for the copy of its own node. The claimant asks it to forget the key once the domain runs
/// again. The key's input doesn't wait for that.
#[nervix_primitives::test]
async fn a_claim_that_settles_during_a_copy_of_its_node_leaves_the_key_with_its_holder() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&unit, unit.no_branches());
    let beta = tenant("beta");
    assert!(!claims.runs(&beta));
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    unit.begin_capture();
    claims.install(&beta, 4).await;
    claims.store_owed();
    claims.saved().await;
    claims.settle(&beta).await;
    claims.assert_unsettled().await;

    unit.resume();

    claims.asked_to_forget(&beta).await;
}

/// A unit that ended during a copy of its node no longer speaks for the key it claimed: whoever
/// runs the unit next may have come back without the key, and then the holder has the only state of
/// it. So the holder is never asked on behalf of the ended unit.
#[nervix_primitives::test]
async fn a_unit_that_ended_during_a_copy_of_its_node_asks_no_holder_afterwards() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&unit, unit.no_branches());
    let beta = tenant("beta");
    assert!(!claims.runs(&beta));
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    unit.begin_capture();
    claims.install(&beta, 4).await;
    claims.store_owed();
    claims.saved().await;
    claims.settle(&beta).await;
    claims.assert_unsettled().await;

    // The unit comes back without the key, and its next moves know nothing of the claim.
    drop(std::mem::replace(&mut claims.parts, unit.no_branches()));
    let next = DrivenClaims::begin(&unit, unit.no_branches());
    drop(std::mem::replace(&mut claims.moves, next.moves));
    unit.resume();

    claims.assert_unsettled().await;
}

/// The forgets that a restored unit still owes wait for the end of its node's copy as well.
#[nervix_primitives::test]
async fn a_restored_unit_tells_no_holder_to_forget_a_key_during_a_copy_of_its_node() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let partition = unit.follow_partition();
    partition.replace(1, [(beta.clone(), 4)]);
    let parts = unit.restored_branches(&[(&beta, 4)]).await;
    let mut claims = DrivenClaims::begin(&unit, parts);
    claims.failed_catalog_read().await;
    unit.begin_capture();
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    claims.store_owed();
    claims.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    claims.assert_unsettled().await;

    unit.resume();

    claims.asked_to_forget(&beta).await;
}

/// A step that changes a branch may also end it. So nothing is settled for its key before the step
/// is over, and once the branch has ended the unit owes nothing for it.
#[nervix_primitives::test]
async fn a_restored_key_stays_undecided_while_a_step_changes_its_branch() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let partition = unit.follow_partition();
    partition.replace(1, [(beta.clone(), 4)]);
    let mut parts = unit.no_branches();
    parts.restored(
        Some(beta.clone()),
        Timestamp::from_unix_nanos(1_000),
        4,
        ProcessorBranchSlot::Changing { claimed_copy: None },
    );
    let mut claims = DrivenClaims::begin(&unit, parts);
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    assert!(claims.moves.may_owe_forgets());
    claims.store_owed();
    assert!(!claims.save.runs(), "no holder is to be told anything yet");

    claims.parts.remove(&Some(beta.clone()));
    claims.settle_owed();
    assert!(!claims.moves.may_owe_forgets());
    claims.store_owed();
    assert!(!claims.save.runs());
    assert!(
        !claims.runs(&beta),
        "the key's next input claims it from the holder that still has it"
    );
    assert_eq!(unit.counts(), Some(ONE_CLAIM));
}

/// The branch of a key can have ended while the node of the unit that claimed it was down. The
/// unit's loop ends a copy that no partition names before it takes any input, so the key's first
/// input claims the key anew instead of running on that copy.
#[nervix_primitives::test]
async fn a_restored_unit_ends_a_copy_no_partition_names_before_it_takes_input() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    unit.store_crashed_unit(&beta).await;
    let _partition = unit.decide_partition();
    let _others = unit.decide_other_partitions();
    let input = unit.feed();
    let processor = unit.start(&input).await;
    processor.until_it_runs(&[]).await;

    let completion = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    unit.until_counts(ONE_CLAIM).await;
    processor.stop().await;
    assert!(
        matches!(ack_outcome(completion).await, AckOutcome::NoAck(_)),
        "the state of a claim in flight lies in its holder, so its input goes back to its source"
    );
}

/// An activation starts a unit before it publishes the revision its node routes by. Until then the
/// node still finds a key in its partition of the previous count, whose table can name a lifetime
/// that has ended since. The unit goes by the table of its own partition from its start, which
/// names the key's next lifetime here.
#[nervix_primitives::test]
async fn a_unit_started_before_its_revision_is_published_goes_by_its_own_partitions_table() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    unit.store_crashed_unit(&beta).await;
    let partition = unit.decide_partition_before_its_revision_is_published(&beta, 4);
    partition.replace(1, [(beta.clone(), 9)]);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    processor.until_it_runs(&[]).await;
    processor.stop().await;
}

/// Nor does the unit owe anything for a lifetime that ended, although the previous count's partition
/// still names it.
#[nervix_primitives::test]
async fn a_unit_started_before_its_revision_is_published_owes_nothing_for_an_ended_copy() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let partition = unit.decide_partition_before_its_revision_is_published(&beta, 4);
    partition.replace(1, [(beta.clone(), 9)]);
    let parts = unit.restored_branches(&[(&beta, 4)]).await;
    let mut claims = DrivenClaims::begin(&unit, parts);
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    claims.store_owed();
    assert!(
        !claims.save.runs(),
        "the key's holder keeps its newest state"
    );
    assert!(!claims.moves.may_owe_forgets());
}

/// The partition's table can reach the node after the catalog was read. Until its owner confirmed
/// it, nothing says whether the branch of a restored key still goes on, so no holder is told to
/// forget the key. Once the confirmed table names the copy, the unit stores a list of its own
/// before it tells the holder.
#[nervix_primitives::test]
async fn a_restored_unit_settles_its_claims_once_its_partitions_table_arrives() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    unit.store_crashed_unit(&beta).await;
    let mut owner = SilentOwner::beside(&unit.runtime).await;
    let partition = unit.follow_partition_of(owner.node.clone());
    let input = unit.feed();
    let processor = unit.start(&input).await;
    report_catalog(&processor, &[&beta]).await;
    processor.until_it_runs(&[(Some(beta.clone()), 4)]).await;
    assert_eq!(unit.stored_revision(), Some(5));

    owner.until_asked_about_its_table().await;
    partition.replace(1, [(beta.clone(), 4)]);
    owner.confirm_table();
    timeout(WAIT, async {
        while unit.stored_revision() == Some(5) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the unit stores its own list before it settles a claim it restored");
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    processor.stop().await;
}

/// A transition ends once no unit holds a key of another one. A unit can still start from an older
/// list that names a key it gave away, as when a replica is promoted before it fetched the newest.
/// The unit leaves that key out by itself: no table of its partition has reached the node, and the
/// key's newest state lies in the unit that took it over. Its next list names the key no longer.
#[nervix_primitives::test]
async fn a_unit_that_comes_back_after_its_transition_leaves_out_the_key_it_gave_away() {
    let mut unit = RepartitionedUnit::holder(Duration::from_millis(200));
    unit.end_transition();
    let _partition = unit.follow_partition();
    unit.store_crashed_holder().await;
    let gamma = tenant("gamma");
    let input = unit.feed();
    let processor = unit
        .fixture
        .start(&unit.runtime, &unit.domain, &input, Vec::new());
    processor.until_it_runs(&[(Some(gamma.clone()), 4)]).await;
    unit.until_window_holds(&gamma, &[20]).await;
    timeout(WAIT, async {
        while unit.stored() != named_branches(&[&gamma]) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the unit's next snapshot names only the keys that are still its own");
    processor.stop().await;
}

/// A planned move captures a holder's branches while the unit is frozen, and the unit's next owner
/// restores them. A key the unit forgot after the capture would be held there again, with nobody
/// left to ask for its end. The frozen unit still gives the key to its claimant, whose own move may
/// wait for it, and forgets its copy only once the freeze ends.
#[nervix_primitives::test]
async fn a_frozen_holder_gives_a_key_away_and_forgets_it_only_once_its_freeze_ends() {
    let mut unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    let _partition = unit.follow_partition();
    unit.store_crashed_holder().await;
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let gamma = tenant("gamma");
    processor
        .until_it_runs(&[(Some(beta.clone()), 3), (Some(gamma.clone()), 4)])
        .await;
    let freeze = unit.freeze();
    let captured = processor
        .checkpoint_for(freeze.checkpoint())
        .await
        .expect("the frozen unit answers its move's checkpoint");
    let captured = branch_lifetimes(&captured)
        .into_iter()
        .map(|(key, _)| key)
        .collect::<Vec<_>>();
    assert!(
        captured.contains(&Some(beta.clone())),
        "the move takes the key to the unit's next owner"
    );

    let released = unit
        .answer_claimant(&processor, &beta, |reply| HolderStep::Release {
            time: PartitionReleaseTime::WorkFinished,
            reply,
        })
        .await;
    assert!(
        matches!(released, Ok(PartitionClaimOutcome::Released { .. })),
        "{released:?}"
    );
    let forgotten = unit
        .answer_claimant(&processor, &beta, |reply| HolderStep::Forget {
            confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
            reply,
        })
        .await;
    assert!(
        matches!(forgotten, Err(RemoteOperationFailure::NotReady { .. })),
        "a frozen unit is not ready to forget a key"
    );

    // The move is given up, which changes nothing the unit holds. The refused claimant asks again
    // only once what the unit publishes changed.
    let mut published = unit.runtime.inner.partition_holdings.subscribe();
    freeze.lift();
    timeout(WAIT, published.changed())
        .await
        .expect("the unit publishes its holdings again once its freeze ended")
        .expect("the node keeps the registry of its units' holdings");
    let forgotten = unit
        .answer_claimant(&processor, &beta, |reply| HolderStep::Forget {
            confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
            reply,
        })
        .await;
    assert!(forgotten.is_ok(), "the unit takes the forget it refused");
    let left = processor
        .checkpoint()
        .await
        .expect("the unit checkpoints its branches");
    assert_eq!(branch_lifetimes(&left), [(Some(gamma), 4)]);
    processor.stop().await;
}

/// While the transition is open, the unit that takes the key over may not have done so yet. The
/// same unit then brings the key back and holds it for the other one.
#[nervix_primitives::test]
async fn a_unit_that_comes_back_inside_its_transition_keeps_the_key_it_has_to_give_away() {
    let mut unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    let _partition = unit.follow_partition();
    unit.store_crashed_holder().await;
    let input = unit.feed();
    let processor = unit.start(&input).await;
    processor
        .until_it_runs(&[(Some(tenant("beta")), 3), (Some(tenant("gamma")), 4)])
        .await;
    unit.until_counts(UnitPartitionCounts {
        held: 1,
        claiming: 0,
        waiting: 0,
        claimed: 0,
    })
    .await;
    processor.stop().await;
}

/// Only a count that places the keys itself tells a unit which of them left it. The external
/// producer of an inherited parametrizer places its keys, and unparametrized work has no key.
#[nervix_primitives::test]
async fn only_a_direct_count_tells_a_unit_which_keys_left_it() {
    let [beta, gamma] = ["beta", "gamma"].map(|name| Some(tenant(name)));
    let mut unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    let stored_during = [None, Some(unit.transition.epoch)];
    for stored_during in stored_during {
        assert!(
            !unit.fixture.template.has_moved_away(&beta, stored_during),
            "the unit holds the key until the other unit took it over"
        );
        assert!(!unit.fixture.template.has_moved_away(&gamma, stored_during));
    }

    unit.end_transition();
    for stored_during in stored_during {
        assert!(unit.fixture.template.has_moved_away(&beta, stored_during));
        assert!(
            !unit.fixture.template.has_moved_away(&gamma, stored_during),
            "the new count leaves the key where it was"
        );
    }

    unit.fixture
        .divide_relays_by(RelayPartitioning::of_partitions(
            ResolvedParametrizerPartitions::Inherited(PARTITIONS),
        ));
    assert!(!unit.fixture.template.has_moved_away(&beta, None));

    unit.fixture.divide_relays_by(RelayPartitioning::Whole);
    unit.fixture.template.owner =
        NodeUnitRef::new(unit.fixture.template.owner.node.clone(), Unit::SINGLE);
    assert!(!unit.fixture.template.has_moved_away(&None, None));
    assert!(!unit.fixture.template.has_moved_away(&beta, None));
}

/// A change of the count moves keys to a unit that may have had them before an earlier change. The
/// change in which the unit stored a list tells which of the two a key in it is: one the unit
/// claimed, or a leftover. Where an external producer places the keys, no count tells either.
#[nervix_primitives::test]
async fn the_change_a_list_was_stored_in_tells_which_moving_keys_the_unit_claimed() {
    let beta = Some(tenant("beta"));
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let present = unit.transition.epoch;
    assert!(
        !unit.fixture.template.has_moved_away(&beta, Some(present)),
        "the unit stores a list in this change once it claimed the key"
    );
    let earlier = [None, Some(PartitionEpochNumber::FIRST)];
    for stored_during in earlier {
        assert!(
            unit.fixture.template.has_moved_away(&beta, stored_during),
            "the key's newest state lies in the unit that has to give it up"
        );
    }

    unit.inherit_partitions();
    for stored_during in earlier {
        assert!(!unit.fixture.template.has_moved_away(&beta, stored_during));
    }
}

/// Only a record tells a unit that a key which inherits its partition belongs there. A branch the
/// unit brought along is one it may hold for another unit until then, and its own from then on,
/// whatever other units have for the key. A branch it took over names where it came from.
#[nervix_primitives::test]
async fn a_branch_is_the_units_own_once_a_record_of_its_inherited_key_arrived() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    unit.inherit_partitions();
    let epoch = unit.transition.epoch;
    let [beta, zeta] = ["beta", "zeta"]
        .map(|name| crate::runtime::test_fixtures::inherited_tenant_key(name, 1, epoch));
    let parts = unit.restored_branches(&[(&beta, 3)]).await;
    let mut claims = DrivenClaims::begin(&unit, parts);
    assert_eq!(claims.origin_of(&beta), Some(StateOrigin::Unknown));

    assert!(
        !claims.runs(&beta),
        "the unit asks first whether another unit has the key"
    );
    assert_eq!(claims.origin_of(&beta), None, "the key is on its way");
    let located = claims.progress(ClaimProgress::Located {
        key: beta.clone(),
        result: Ok(None),
        offer: None,
    });
    assert!(
        located.install.is_none() && located.refused.is_none(),
        "no other unit has the key, so no claim brings its branch"
    );
    assert_eq!(claims.origin_of(&beta), Some(StateOrigin::Own));
    assert!(claims.runs(&beta), "the key's input runs where it belongs");

    assert!(!claims.runs(&zeta));
    let located = claims.progress(ClaimProgress::Located {
        key: zeta.clone(),
        result: Ok(Some(LocatedKey::only_in(HOLDER))),
        offer: None,
    });
    assert!(
        located.install.is_none() && located.refused.is_none(),
        "the claim has yet to bring the branch"
    );
    claims.install(&zeta, 4).await;
    assert_eq!(
        claims.origin_of(&zeta),
        None,
        "the key is on its way until a stored lifecycle names it"
    );
    claims.store_owed();
    claims.saved().await;
    claims.settle(&zeta).await;
    assert_eq!(
        claims.origin_of(&zeta),
        Some(StateOrigin::Claimed(ClaimOrigin {
            holder: HOLDER,
            start: holder_start(1),
        }))
    );
}

/// A key that another unit could hold and that none does begins where its first input came, after
/// one lookup.
#[nervix_primitives::test]
async fn a_key_that_no_unit_holds_begins_where_its_first_input_came() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    unit.inherit_partitions();
    let beta =
        crate::runtime::test_fixtures::inherited_tenant_key("beta", 1, unit.transition.epoch);
    let mut claims = DrivenClaims::begin(&unit, unit.no_branches());
    assert!(
        !claims.runs(&beta),
        "the unit asks first whether another unit has the key"
    );
    let located = claims.progress(ClaimProgress::Located {
        key: beta.clone(),
        result: Ok(None),
        offer: None,
    });
    assert!(
        located.install.is_none() && located.refused.is_none(),
        "no unit has a branch to bring"
    );
    assert!(
        claims.runs(&beta),
        "no unit holds the key, so its first input begins it here"
    );
}

/// Where the count places the keys, one unit at most holds a key for another, so a unit never needs
/// to tell a branch of its own from one it took over before it started anew.
#[nervix_primitives::test]
async fn a_direct_count_leaves_the_origin_of_a_restored_branch_unknown() {
    let beta = tenant("beta");
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let parts = unit.restored_branches(&[(&beta, 3)]).await;
    let mut claims = DrivenClaims::begin(&unit, parts);

    assert!(claims.runs(&beta));
    assert_eq!(claims.origin_of(&beta), Some(StateOrigin::Unknown));
}

/// A unit that restored no key another unit may hold owes no forget, so it reads its catalog only
/// when an input asks for it.
#[nervix_primitives::test]
async fn a_unit_that_claimed_nothing_before_reads_no_catalog_at_its_start() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&unit, unit.no_branches());
    // A read the unit started would report its failure at once on this node.
    sleep(Duration::from_millis(50)).await;
    assert!(claims.reports.recv().now_or_never().is_none());

    assert!(!claims.runs(&tenant("beta")));
    let read = timeout(WAIT, claims.reports.recv())
        .await
        .expect("the first input of a key that may lie elsewhere starts the read");
    assert!(matches!(
        read,
        Some(ProcessorNodeCommand::PartitionClaim(
            ClaimProgress::CatalogRead(Err(_))
        ))
    ));
}

/// While every node stops, a node that has to help move a key can be gone for good. The unit then
/// refuses the input that waits for the key, which its source sends again. The key's holder stays
/// known, so the next input asks for the key's state again instead of beginning without it.
#[nervix_primitives::test]
async fn a_unit_refuses_the_input_of_a_key_once_a_node_that_has_to_help_move_it_is_lost() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let beta = tenant("beta");

    let unread = unit.send(&input, &beta, 10).await;
    // A checkpoint answers once the unit has looked at everything that waited before it.
    processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    report(
        &processor,
        ClaimProgress::CatalogRead(Err(unit.lost_owner())),
    )
    .await;
    assert_refused(unread, LOST_OWNER_REFUSAL).await;
    unit.until_counts(UnitPartitionCounts::default()).await;

    let unclaimed = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    unit.until_counts(ONE_CLAIM).await;
    let failed = ClaimProgress::Claimed {
        key: beta.clone(),
        copies: LocatedKey::only_in(HOLDER),
        result: Err(unit.lost_owner()),
        offer: None,
    };
    report(&processor, failed).await;
    assert_refused(unclaimed, LOST_OWNER_REFUSAL).await;
    unit.until_counts(UnitPartitionCounts::default()).await;

    let next = unit.send(&input, &beta, 30).await;
    unit.until_counts(ONE_CLAIM).await;
    report(&processor, installed_claim(&beta, 4)).await;
    unit.until_window_holds(&beta, &[30]).await;
    assert_eq!(ack_outcome(next).await, AckOutcome::Ack);
    processor.stop().await;
}

/// A statement that changes the state of a key has the unit ask for the key as a record does, and
/// that can end the same way. The state then still lies with its holder, so the unit cannot say that
/// the key has none. It drops the statement's question, and the statement asks the unit's next run.
#[nervix_primitives::test]
async fn a_unit_answers_no_statement_about_a_key_once_a_node_that_has_to_help_move_it_is_lost() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let sought = UnitPartitionCounts {
        claiming: 0,
        ..ONE_CLAIM
    };

    let unread = seek(&processor, &beta).await;
    unit.until_counts(sought).await;
    report(
        &processor,
        ClaimProgress::CatalogRead(Err(unit.lost_owner())),
    )
    .await;
    assert_unanswered(unread).await;
    unit.until_counts(UnitPartitionCounts::default()).await;

    let unclaimed = seek(&processor, &beta).await;
    unit.until_counts(sought).await;
    report_catalog(&processor, &[&beta]).await;
    unit.until_counts(ONE_CLAIM).await;
    let failed = ClaimProgress::Claimed {
        key: beta.clone(),
        copies: LocatedKey::only_in(HOLDER),
        result: Err(unit.lost_owner()),
        offer: None,
    };
    report(&processor, failed).await;
    assert_unanswered(unclaimed).await;
    unit.until_counts(UnitPartitionCounts::default()).await;

    let found = seek(&processor, &beta).await;
    unit.until_counts(ONE_CLAIM).await;
    report(&processor, installed_claim(&beta, 4)).await;
    let places = timeout(WAIT, found)
        .await
        .expect("the claim brings the key's branch here")
        .expect("the unit answers the statement");
    assert!(
        matches!(
            places.as_slice(),
            [StatePlace::Here {
                state: UnitBranch::Running { .. },
                own: false,
            }]
        ),
        "the unit still knew the key's holder, and asked it for the key again"
    );
    processor.stop().await;
}

/// The unit's loop saves the lifecycle beside its other work. While the save waits for memory the
/// unit answers and the claimed key's input waits. Once the lifecycle is stored, the input runs.
#[nervix_primitives::test]
async fn a_unit_runs_a_claimed_keys_input_once_the_lifecycle_that_names_it_is_stored() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let mut first = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;
    let second = unit.send(&input, &beta, 30).await;
    assert!(
        first.wait_for_progress().now_or_never().is_none(),
        "the key's input waits for the lifecycle that names it"
    );
    assert_eq!(unit.stored(), None);

    held.release();
    for completion in [first, second] {
        assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    }
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    unit.until_window_holds(&beta, &[20, 30]).await;
    processor.stop().await;
}

/// A record whose key another unit holds stays in its relay until a stored lifecycle names the key.
/// A planned move waits for what the relays hold for the unit before it freezes it, so the state it
/// captures always has the key a record asked for.
#[nervix_primitives::test]
async fn a_planned_move_waits_until_the_key_a_record_asked_for_has_settled() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let input = unit.feed();
    input.run_on_node();
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let record = unit.send(&input, &beta, 20).await;
    unit.until_counts(UnitPartitionCounts {
        claiming: 0,
        ..ONE_CLAIM
    })
    .await;
    assert!(
        unit.begin_planned_move().is_none(),
        "the unit still looks for the key's holder"
    );

    report(
        &processor,
        ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))),
    )
    .await;
    unit.until_counts(ONE_CLAIM).await;
    assert!(
        unit.begin_planned_move().is_none(),
        "the unit claims the key"
    );

    let held = unit.install_while_its_save_waits(&processor, &beta).await;
    assert!(
        unit.begin_planned_move().is_none(),
        "no stored lifecycle names the installed key yet"
    );

    held.release();
    assert_eq!(ack_outcome(record).await, AckOutcome::Ack);
    let planned_move = timeout(WAIT, async {
        loop {
            if let Some(planned_move) = unit.begin_planned_move() {
                return planned_move;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("nothing is left to wait for once the key has settled");
    let captured = processor
        .checkpoint_for(planned_move.checkpoint())
        .await
        .expect("the frozen unit answers its move's checkpoint");
    assert_eq!(branch_lifetimes(&captured), [(Some(beta), 4)]);

    planned_move.give_up();
    processor.stop().await;
}

/// A statement asks for a key that left its holder while no input of the key waits, so a planned
/// move can freeze the unit and capture its branches while the claim is under way. A branch
/// installed after the capture would stay behind with this owner, and its holder would be told to
/// forget it. The frozen unit leaves the key with its holder, and takes it in, for the statement
/// too, once the freeze ends.
#[nervix_primitives::test]
async fn a_frozen_unit_takes_in_a_key_a_statement_asked_for_only_once_its_freeze_ends() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let mut found = seek(&processor, &beta).await;
    unit.until_counts(UnitPartitionCounts {
        claiming: 0,
        ..ONE_CLAIM
    })
    .await;
    report(
        &processor,
        ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))),
    )
    .await;
    unit.until_counts(ONE_CLAIM).await;
    let freeze = unit.freeze();
    let captured = processor
        .checkpoint_for(freeze.checkpoint())
        .await
        .expect("the frozen unit answers its move's checkpoint");
    assert!(
        branch_lifetimes(&captured).is_empty(),
        "the move captures no branch of a key that is still claimed"
    );

    report(&processor, installed_claim(&beta, 4)).await;
    let held = processor
        .checkpoint_for(freeze.checkpoint())
        .await
        .expect("the frozen unit answers a second checkpoint");
    assert!(
        branch_lifetimes(&held).is_empty(),
        "a key the move did not capture still belongs to its holder"
    );
    assert_eq!(
        unit.counts(),
        Some(ONE_CLAIM),
        "the claim is not settled, so nothing asks the holder to forget the key"
    );
    assert!(
        found.try_recv().is_err(),
        "the statement waits for the key with the claim"
    );

    freeze.lift();
    let places = timeout(WAIT, found)
        .await
        .expect("the claim goes on once the freeze ended")
        .expect("the unit answers the statement");
    assert!(
        matches!(
            places.as_slice(),
            [StatePlace::Here {
                state: UnitBranch::Running { .. },
                own: false,
            }]
        ),
        "the statement finds the key's branch where it belongs"
    );
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    processor.stop().await;
}

/// The fixture's unit finds or claims one key at a time. A claim whose branch runs here already, and
/// which waits only for its stored lifecycle, leaves that place free, so the unit goes on with its
/// other keys' input while the lifecycle is saved.
#[nervix_primitives::test]
async fn a_unit_takes_its_other_keys_input_while_an_installed_claim_waits_for_its_lifecycle() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let mut claimed = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;

    // No unit holds `upsilon`, so its branch begins here at once.
    let other = unit.send(&input, &tenant("upsilon"), 30).await;
    assert_eq!(ack_outcome(other).await, AckOutcome::Ack);
    assert!(
        claimed.wait_for_progress().now_or_never().is_none(),
        "the claimed key's input still waits for the lifecycle that names it"
    );

    held.release();
    assert_eq!(ack_outcome(claimed).await, AckOutcome::Ack);
    processor.stop().await;
}

/// A node can miss that a partition took a key over, because the partition's owner publishes its
/// decisions only to the nodes it sees running. The unit compares its branches with its node's
/// tables each time its own partition's changes, and leaves out the branch of a claim that still
/// waits for its lifecycle: ended now, the branch would take the state its claim brought with it.
#[nervix_primitives::test]
async fn a_unit_keeps_the_branch_of_a_waiting_claim_that_no_table_names() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let zeta = tenant("zeta");
    unit.store_crashed_unit(&zeta).await;
    let partition = unit.follow_partition();
    partition.replace(1, [(zeta.clone(), 4)]);
    let others = unit.follow_other_partitions(&named("node-1"));
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let mut completion = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;
    processor
        .until_it_runs(&[(Some(zeta.clone()), 4), (Some(beta.clone()), 4)])
        .await;

    // The branch the unit restored ends, which shows that the unit compared all of them. The last
    // save of its window waits for the same room as the claim's save, and every checkpoint of the
    // unit waits for that end, so only a read tells which branches still run.
    let running = timeout(WAIT, async {
        loop {
            for other in others.values() {
                other.receive_complete_table(2, []).await;
            }
            partition.receive_complete_table(2, []).await;
            let running = processor
                .inspected_branches()
                .await
                .expect("a unit that restored its branches names those it runs");
            if !running.contains(&Some(zeta.clone())) {
                return running;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the unit ends the branch no partition's table names any more");
    assert_eq!(
        running,
        [Some(beta)],
        "the branch whose claim still waits goes on"
    );
    assert!(
        completion.wait_for_progress().now_or_never().is_none(),
        "the key's input still waits for the lifecycle that names it"
    );

    // No owner of the partition runs here to answer for the key once its claim settles, so the
    // unit ends where it stands, before its save finds room.
    processor.task.abort();
    let ended = timeout(WAIT, processor.task)
        .await
        .expect("the aborted task ends");
    assert!(ended.is_err(), "the unit had no time to end itself");
    held.release();
}

/// The save beside the loop charges the bulk class for all it holds. A lifecycle that needs more
/// than the whole class can never be admitted there, so the unit stores it with its own snapshot,
/// which takes no charge, at once and not at its next interval.
#[nervix_primitives::test]
async fn a_unit_stores_a_lifecycle_too_large_for_a_claims_save_at_once() {
    /// The length of a tenant's name. A save holds about three times its lifecycle, so the small
    /// bulk class has room for one that names two such keys and never for one that names three.
    /// The store takes no state of a branch whose key is much longer.
    const LONG_NAME: usize = 60_000;

    let unit = RepartitionedUnit::on(small_quiesce_executor(), SNAPSHOTS_LATER);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    // The count's change moves each of these keys from the holder to the claimant.
    let first = tenant(&"g".repeat(LONG_NAME));
    let second = tenant(&"t".repeat(LONG_NAME));
    let third = tenant(&"u".repeat(LONG_NAME));
    let first_input = unit.send(&input, &first, 20).await;
    report_catalog(&processor, &[&first, &second, &third]).await;
    report(&processor, installed_claim(&first, 4)).await;
    assert_eq!(ack_outcome(first_input).await, AckOutcome::Ack);

    for (key, incarnation) in [(&second, 6), (&third, 8)] {
        let claimed = unit.send(&input, key, 30).await;
        processor
            .checkpoint()
            .await
            .expect("the processor checkpoints its branches");
        report(&processor, installed_claim(key, incarnation)).await;
        assert_eq!(ack_outcome(claimed).await, AckOutcome::Ack);
    }
    assert_eq!(unit.stored(), named_branches(&[&first, &second, &third]));
    processor.stop().await;
}

/// An enforced stop can end a unit where it stands: after a claim's save, and before the unit's
/// next snapshot. Started again in the same process, the unit goes on from the lifecycle that save
/// stored, and not from the older one the node still holds in memory.
#[nervix_primitives::test]
async fn a_unit_ended_after_a_claims_save_goes_on_from_the_lifecycle_the_save_stored() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    // The unit's last snapshot named no branch.
    let snapshot = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 1,
        payload: encode_branch_lru_snapshot(&[], None).expect("an empty lifecycle encodes"),
    };
    unit.runtime
        .replicated_branch_lifecycle(&unit.lifecycle_placement())
        .publish(snapshot);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let completion = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    report(&processor, installed_claim(&beta, 4)).await;
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    assert_eq!(unit.stored(), named_branches(&[&beta]));

    processor.task.abort();
    let ended = timeout(WAIT, processor.task)
        .await
        .expect("the aborted task ends");
    assert!(ended.is_err(), "the unit had no time to end itself");
    let restarted = unit.start(&input).await;
    restarted.until_it_runs(&[(Some(beta), 4)]).await;
    restarted.stop().await;
}

/// Any save of the unit's lifecycle settles the claims it names. The unit's periodic snapshot takes
/// no memory from the bulk class, so it settles a claim whose own save finds no room there.
#[nervix_primitives::test]
async fn a_units_own_snapshot_settles_a_claim_whose_save_finds_no_memory() {
    let unit = RepartitionedUnit::new(Duration::from_millis(200));
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let completion = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    let held = HeldQuiesceMemory::hold(&unit.executor);
    report(&processor, installed_claim(&beta, 4)).await;
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    held.release();
    processor.stop().await;
}

/// A unit that ends asks its partition's owner nothing, so it settles the installed claims whose
/// branches its node's table names, and those branches run what waits for them. A claim whose branch
/// the table does not name, or names in another lifetime, stays with its holder, and its key's input
/// goes back to its source once the unit has let go of its relays.
#[nervix_primitives::test]
async fn a_unit_that_ends_settles_only_the_claims_whose_branches_its_table_names() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let [kept, removed, replaced] = ["beta", "zeta", "upsilon"].map(tenant);
    let partition = unit.follow_partition();
    partition.replace(1, [(kept.clone(), 4), (replaced.clone(), 9)]);
    let input = unit.feed();
    let owner = unit.fixture.template.owner.clone();
    let relays = UnitRelays::asking_nobody(
        vec![input.input(&owner)],
        unit.runtime.unit_quiesce_counters(&unit.domain, owner),
    );
    let named_input = unit.send(&input, &kept, 20).await;
    let unnamed_input = unit.send(&input, &removed, 20).await;
    let renamed_input = unit.send(&input, &replaced, 20).await;
    let mut claims = DrivenClaims::begin(&unit, unit.no_branches());
    let keys = [&kept, &removed, &replaced];
    for key in keys {
        assert!(!claims.runs(key));
    }
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&keys))));
    for key in keys {
        claims.install(key, 4).await;
    }
    assert!(claims.moves.awaits_stored_lifecycle(&claims.parts));
    assert_eq!(input.unread(), 3, "no claimed key's input runs yet");

    claims
        .moves
        .settle_installed(&unit.runtime, &unit.domain, &claims.parts, &relays);
    assert_eq!(
        ack_outcome(named_input).await,
        AckOutcome::Ack,
        "the branch the table names in its own lifetime runs what waits for it"
    );
    assert_eq!(input.unread(), 2, "no other branch reads");

    drop(claims);
    drop(relays);
    for refused in [unnamed_input, renamed_input] {
        assert!(
            matches!(ack_outcome(refused).await, AckOutcome::NoAck(_)),
            "the input of a claim that stays with its holder goes back to its source"
        );
    }
}

/// A unit that stops while an installed claim waits for its lifecycle stores that lifecycle itself
/// and runs the key's input, whose state its node holds. Only the input of a claim still in flight,
/// whose state lies in its holder, is refused, once the unit has ended. The unit waits for no one: a
/// domain's teardown takes the execution, which names the partition's owner, out of the node before
/// the domain's units end.
#[nervix_primitives::test]
async fn a_unit_that_stops_runs_the_input_of_a_claim_that_waits_for_its_lifecycle() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let zeta = tenant("zeta");
    let partition = unit.follow_partition();
    partition.replace(1, [(beta.clone(), 4)]);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let installed = unit.send(&input, &beta, 20).await;
    let in_flight = unit.send(&input, &zeta, 30).await;
    report_catalog(&processor, &[&beta, &zeta]).await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;

    let execution = unit.runtime.inner.executions.remove(&unit.domain);
    assert!(
        execution.is_some(),
        "the node ran the domain until its teardown"
    );
    processor.shutdown.send_replace(true);
    held.release();
    assert_eq!(ack_outcome(installed).await, AckOutcome::Ack);
    assert!(
        matches!(ack_outcome(in_flight).await, AckOutcome::NoAck(_)),
        "the state of a claim in flight lies in its holder, so its input goes back to its source"
    );
    timeout(WAIT, processor.task)
        .await
        .expect("the processor task stops")
        .expect("the processor task joins");
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    unit.until_window_holds(&beta, &[20]).await;
}

/// A unit that ends and cannot store its lifecycle settles none of its installed claims. Nothing
/// stored names their keys, so a restart would not bring their branches back: the keys stay with
/// their holders, and the input goes back to its source, which sends it again.
#[nervix_primitives::test]
async fn a_unit_that_cannot_store_its_last_lifecycle_refuses_the_input_of_its_installed_claims() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let partition = unit.follow_partition();
    partition.replace(1, [(beta.clone(), 4)]);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let completion = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;

    let placement = unit.lifecycle_placement();
    // Without the identity its state is stored under, the unit has no place for its lifecycle.
    unit.runtime.clear_state_identities(&unit.domain);
    let mut logs = ReportLogObserver::new();
    let _observed = logs.observe_thread();
    processor.shutdown.send_replace(true);
    // By then the unit has withdrawn the claim's own save, so the room that frees stores no
    // lifecycle and serves only the last save of the branch's window.
    timeout(
        WAIT,
        logs.until(
            "failed to store the branch lifecycle that names claimed keys as their unit ended; \
             their input stays in the relays",
        ),
    )
    .await
    .expect("the unit that ends finds no place for its lifecycle");
    held.release();
    assert!(
        matches!(ack_outcome(completion).await, AckOutcome::NoAck(_)),
        "input whose branch no stored lifecycle names goes back to its source"
    );
    timeout(WAIT, processor.task)
        .await
        .expect("the processor task stops")
        .expect("the processor task joins");
    let stored = unit
        .runtime
        .stored_runtime_state_snapshot(&placement)
        .expect("the state store reads the lifecycle");
    assert!(stored.is_none(), "the unit stored no lifecycle");
}

/// The store keeps the lifecycle of the unit's later owner instead of the last one the unit stores.
/// That later owner never learned of the claim, so no stored lifecycle names the key: its input
/// goes back to its source, and the key stays with its holder.
#[nervix_primitives::test]
async fn a_unit_refuses_its_claims_input_when_the_store_keeps_another_owners_lifecycle() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let partition = unit.follow_partition();
    partition.replace(1, [(beta.clone(), 4)]);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let completion = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;

    let later_owners = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(9),
        lsm: 1,
        payload: encode_branch_lru_snapshot(&[], None).expect("an empty lifecycle encodes"),
    };
    unit.runtime
        .inner
        .state_store
        .as_ref()
        .expect("the unit's node keeps its state")
        .persist_captured_snapshot(&unit.lifecycle_placement(), &later_owners)
        .expect("the later owner's lifecycle is stored");
    // The claim's own save writes after the later owner's and is refused, so the last save of the
    // unit decides about the input.
    held.release();
    processor.stop().await;
    assert!(
        matches!(ack_outcome(completion).await, AckOutcome::NoAck(_)),
        "input whose branch no stored lifecycle names goes back to its source"
    );
    assert_eq!(
        unit.stored(),
        named_branches(&[]),
        "the store still holds the later owner's lifecycle"
    );
}

/// A unit handed to another node while an installed claim waits for its lifecycle runs the key's
/// input before it hands the branch over, so its successor goes on with that input's effect.
#[nervix_primitives::test]
async fn a_unit_that_is_handed_over_runs_the_input_of_a_claim_that_waits_for_its_lifecycle() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let partition = unit.follow_partition();
    partition.replace(1, [(beta.clone(), 4)]);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let completion = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;

    let (response, handoffs) = oneshot::channel();
    processor
        .commands
        .send(ProcessorNodeCommand::Handoff { response })
        .await
        .expect("the processor takes its handoff");
    held.release();
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    let handoffs = timeout(WAIT, handoffs)
        .await
        .expect("the processor hands its branches over")
        .expect("the processor keeps its response");
    assert_eq!(handoffs.len(), 1, "the claimed key's branch is handed over");
    timeout(WAIT, processor.task)
        .await
        .expect("the processor task stops")
        .expect("the processor task joins");
    assert_eq!(unit.stored(), named_branches(&[&beta]));

    // The successor of the unit goes on from what it was handed. It asks nobody about its input,
    // since no owner of the partition answers on the test's node.
    unit.fixture.template.parametrizer = None;
    unit.fixture.publish_schemas(&unit.runtime, &unit.domain);
    let successor = unit.fixture.spawn(
        &unit.runtime,
        &unit.domain,
        &input,
        handoffs,
        true,
        Duration::from_secs(60),
    );
    let next = unit.send(&input, &beta, 30).await;
    assert_eq!(ack_outcome(next).await, AckOutcome::Ack);
    // The successor's window holds the row its predecessor ran as it ended.
    unit.until_window_holds(&beta, &[20, 30]).await;
    successor.stop().await;
}

/// The old task finishes draining before it learns who holds a key. Its input remains in its
/// relay until the replacement takes the key from the recovered holder and processes it.
#[nervix_primitives::test]
async fn a_local_processor_replacement_keeps_the_input_of_an_unresolved_claim() {
    let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let partition = unit.follow_partition();
    partition.replace(1, [(beta.clone(), 4)]);
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let first = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    unit.until_counts(ONE_CLAIM).await;
    let second = unit.send(&input, &beta, 30).await;
    let work = unit
        .runtime
        .unit_quiesce_counters(&unit.domain, unit.fixture.template.owner.clone());
    assert_eq!(work.queued(), 2, "both batches wait for the claim");

    // An abandoned swap returns both batches to the drain's view without losing either.
    for queued in [0, 2, 0] {
        if queued == 0 {
            UnitTenure::leave_waiting_input(&processor.tenure);
        } else {
            UnitTenure::stay(&processor.tenure);
        }
        timeout(WAIT, async {
            while work.queued_for_handoff() != queued {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the previous task updates the swap's drain without an answer from the holder");
        assert_eq!(work.queued(), 2, "both batches are still in the relay");
    }

    // A schedule swap holds the existing reader registration until its replacement starts.
    let (_, retained_reader) = input.input(&unit.fixture.template.owner);
    let (response, handoffs) = oneshot::channel();
    processor
        .commands
        .send(ProcessorNodeCommand::Handoff { response })
        .await
        .expect("the previous task receives its handoff");
    let handoffs = timeout(WAIT, handoffs)
        .await
        .expect("the handoff finishes while the holder is unavailable")
        .expect("the previous task sends its handoff");
    assert!(handoffs.is_empty(), "the previous task never owned the key");
    timeout(WAIT, processor.task)
        .await
        .expect("the previous task ends")
        .expect("the previous task joins");
    assert_eq!(input.unread(), 2, "the relay keeps the original batches");
    let mut first_ack = std::pin::pin!(first.wait());
    let mut second_ack = std::pin::pin!(second.wait());
    assert!(futures_util::poll!(first_ack.as_mut()).is_pending());
    assert!(futures_util::poll!(second_ack.as_mut()).is_pending());

    let successor = unit.start(&input).await;
    drop(retained_reader);
    report_catalog(&successor, &[&beta]).await;
    unit.until_counts(ONE_CLAIM).await;
    report(&successor, installed_claim(&beta, 4)).await;
    for ack in [first_ack, second_ack] {
        assert_eq!(
            timeout(WAIT, ack).await.expect("the successor answers"),
            AckOutcome::Ack
        );
    }
    unit.until_window_holds(&beta, &[20, 30]).await;
    assert_eq!(
        input.unread(),
        0,
        "the successor consumes both original batches"
    );
    successor.stop().await;
}

/// A dropped unit ends at once, whatever its claims wait for: the save that still waits for its
/// place is withdrawn, the key's input is released as done and nothing is stored.
#[nervix_primitives::test]
async fn a_dropped_unit_releases_the_input_of_a_claim_that_waits_for_its_lifecycle() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let free = unit.free_bulk_bytes();
    let input = unit.feed();
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let completion = unit.send(&input, &beta, 20).await;
    report_catalog(&processor, &[&beta]).await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;

    processor.discard().await;
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    // A save that still waited would take its place as soon as there is room.
    held.release();
    assert_eq!(
        unit.free_bulk_bytes(),
        free,
        "the drop withdrew the save, which holds no place and waits for none"
    );
    assert_eq!(unit.stored(), None, "a dropped unit stores nothing");
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_key_offer_tests.rs"]
mod key_offers;
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_renewed_key_tests.rs"]
mod renewed_keys;

// These tests run their units on the runtime a node starts with, which a Shuttle build has none of.
#[cfg(not(feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_claim_reset_tests.rs"]
mod claim_resets;
