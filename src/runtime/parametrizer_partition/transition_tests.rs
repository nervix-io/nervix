//! How a parametrizer partition's owner leaves a partition transition.
//!
//! Layer: test harness.
//! - **Owns.** The end of every kept owner's transition when a retirement reaches it, in place or
//!   beside an entity swap, with everything only a transition needs; what an owner that ended its
//!   transition answers a claimant that has not; the services of the partitions a retired count
//!   drops; the expiry of an inherited branch during its transition and after it; what keeps a
//!   branch that was taken over in a full partition, and whom that makes wait; what a claim in
//!   progress keeps from another partition's claim, a copy of its owner, another request and a
//!   retirement; what the followers of both partitions learn of a claim that ends early, and when a
//!   branch counts as known to all of them; what the former partition keeps of a claim whose owner
//!   was already replaced; and what a backup's cut keeps from the former partition.
//! - **Depends on.** The production schedule application, partition owner services and a loopback
//!   cluster of one node.
//! - **Must not know.** How the leader finds a transition settled, or how a processor or relay unit
//!   ends its own.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU16, pin::pin, time::Duration};

use futures_util::FutureExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{
    BranchPublicationResponse, PartitionCatalogKey, PartitionReleaseTime,
    PartitionTransitionAnswer, PartitionTransitionRequest, Transport,
};
use nervix_models::{
    AckMode, CheckpointLineage, ClusterSchedule, CreateParametrizer, CreateRelay, CreateSchema,
    ExternalPartition, InheritedPartitionOrigin, MaterializedRelayState, Model, NodeEndpoint,
    NodeSchedule, NodeUnitRef, ParametrizerPartitionEpoch, ParametrizerPartitions, ParseAsType,
    RelayParametrization, ResolvedParametrization, ResolvedParametrizerPartitions, ScheduledDomain,
    SchemaField, SchemaFingerprint,
};
use nervix_primitives::{
    sync::{
        Notify,
        atomic::{AtomicBool, Ordering},
    },
    task::yield_now,
    time::timeout,
};
use nonzero_ext::nonzero;

use super::{
    copy_home::HeldCopy,
    tests::{at, ordered, tenant},
    *,
};
use crate::{
    application::test_fixtures::test_interconnect,
    runtime::{
        branch_lru_state::decode_branch_lru_snapshot,
        test_fixtures::{
            attach_loopback_cluster_over, branch_lifecycle_snapshot, domain, named,
            test_event_relays, test_junction, unpaced_domain_state,
        },
    },
    runtime_schema::RuntimeValue,
};

/// The idle lifetime the test parametrizer declares.
const TTL: Duration = Duration::from_secs(300);

/// `lifetimes` whole idle lifetimes after `instant`.
pub(super) fn lifetimes_after(instant: Timestamp, lifetimes: u32) -> Timestamp {
    let idle = TTL
        .checked_mul(lifetimes)
        .assured("a test counts a handful of lifetimes");
    instant.checked_add(idle).assured("the test instants fit")
}

/// How long a test waits before it reports two partitions that wait for each other. Far longer than
/// either needs on a loaded host.
pub(super) const HANG_GUARD: Duration = Duration::from_secs(30);

/// The node under test.
pub(super) fn local() -> ClusterNodeName {
    named("node-1")
}

/// A node the schedule names and this test never starts.
pub(super) fn elsewhere() -> ClusterNodeName {
    named("node-2")
}

pub(super) fn by_tenant() -> ParametrizerName {
    named("by_tenant")
}

/// The scheduled node of the parametrizer itself.
pub(super) fn parametrizer_node() -> NodeRef {
    NodeRef::new(ModelKind::Parametrizer, ModelName::from(&by_tenant()))
}

pub(in crate::runtime) fn direct(count: u16) -> ResolvedParametrizerPartitions {
    ResolvedParametrizerPartitions::Direct(partitions(count))
}

pub(in crate::runtime) fn inherited(count: u16) -> ResolvedParametrizerPartitions {
    ResolvedParametrizerPartitions::Inherited(partitions(count))
}

fn partitions(count: u16) -> NonZeroU16 {
    NonZeroU16::new(count).assured("the test counts are positive")
}

/// The epoch before the parametrizer's first change of its partitions.
pub(in crate::runtime) fn first_epoch(
    partitions: ResolvedParametrizerPartitions,
) -> ParametrizerPartitionEpoch {
    ParametrizerPartitionEpoch {
        number: PartitionEpochNumber::FIRST,
        partitions,
        transition: None,
    }
}

/// The epoch the change of `from` to `to` partitions begins, in transition.
pub(in crate::runtime) fn changed_epoch(
    from: ResolvedParametrizerPartitions,
    to: ResolvedParametrizerPartitions,
) -> ParametrizerPartitionEpoch {
    ParametrizerPartitionEpoch::changed(Some(&first_epoch(from)), from, to)
}

/// Takes `owner` into the change of its parametrizer's partitions from `from` to `to`.
pub(super) fn begin_transition(
    runtime: &Runtime,
    owner: &mut ParametrizerPartition,
    from: ResolvedParametrizerPartitions,
    to: ResolvedParametrizerPartitions,
) {
    let subject = owner.subject.clone();
    owner.transition = Some(OwnerTransition::begin(
        runtime,
        &subject,
        UnitPartitionTransition {
            parametrizer: subject.parametrizer.clone(),
            epoch: subject.epoch,
            current: RelayPartitioning::of_partitions(to),
            previous: RelayPartitioning::of_partitions(from),
            holding: Default::default(),
            unit: subject.unit,
        },
        Arc::default(),
        &owner.registry,
    ));
}

/// The schema fingerprint of every node of the test domain that belongs to the parametrizer.
const FINGERPRINT: SchemaFingerprint = SchemaFingerprint::from_digest([1; 32]);

/// The key schema of the parametrizer's branches.
fn tenant_key() -> CreateSchema {
    CreateSchema {
        labels: Default::default(),
        name: named("tenant_key"),
        fields: vec![SchemaField {
            name: named("tenant"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }],
    }
}

/// How `epoch` divides the nodes of the parametrizer's branches.
fn parametrization(epoch: &ParametrizerPartitionEpoch) -> Option<ResolvedParametrization> {
    Some(ResolvedParametrization::parametrized(
        by_tenant(),
        tenant_key(),
        epoch.partitions,
    ))
}

/// The unplaced relay `name` of the parametrizer's branches in `epoch`, which keeps of each branch
/// what `state` says.
pub(super) fn tenant_relay(
    name: &str,
    epoch: &ParametrizerPartitionEpoch,
    state: Option<MaterializedRelayState>,
) -> NodeSchedule {
    NodeSchedule::new(
        Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named(name),
            schema: named("event"),
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::parametrized_by(by_tenant()),
            materialized_state: state,
        }),
        FINGERPRINT,
    )
    .with_resolved_parametrization(parametrization(epoch))
}

/// `default` in `epoch` of `by_tenant`, with every unit on the node under test: the parametrizer
/// with the units its transition still holds keys in, a relay of its branches, and a junction
/// outside them that a change can replace.
pub(in crate::runtime) fn scheduled(epoch: &ParametrizerPartitionEpoch) -> ScheduledDomain {
    let events = tenant_relay("tenant_events", epoch, None).placed_on(Some(local()), vec![local()]);
    scheduled_with(epoch, vec![events])
}

/// [`scheduled`] with `relays` in the place of its relay of the parametrizer's branches.
pub(super) fn scheduled_with(
    epoch: &ParametrizerPartitionEpoch,
    relays: Vec<NodeSchedule>,
) -> ScheduledDomain {
    let declared = match epoch.partitions {
        ResolvedParametrizerPartitions::Direct(count) => ParametrizerPartitions::Direct(count),
        ResolvedParametrizerPartitions::Inherited(_) => ParametrizerPartitions::Inherited,
    };
    let mut units = epoch.partitions.units();
    units.extend(epoch.holding_units());
    let parametrizer = NodeSchedule::new(
        Model::Parametrizer(CreateParametrizer {
            labels: Default::default(),
            name: by_tenant(),
            schema: tenant_key().name,
            ttl: format!("{}s", TTL.as_secs()),
            partitions: declared,
            max_branches: nonzero!(1024u64),
        }),
        FINGERPRINT,
    )
    .with_resolved_parametrization(parametrization(epoch))
    .with_units(&units)
    .placed_on(Some(local()), vec![local()]);
    let mut nodes = test_event_relays(&["orders", "copies"]);
    nodes.push(NodeSchedule::new(Model::Schema(tenant_key()), FINGERPRINT));
    nodes.push(parametrizer);
    nodes.extend(relays);
    nodes.push(test_junction("copy_orders", "orders", "copies"));
    ScheduledDomain::new(domain("default"), nodes, Vec::new())
        .with_partition_epochs(BTreeMap::from([(by_tenant(), epoch.clone())]))
}

/// `scheduled` with its junction changed so that applying it replaces the junction.
fn with_replaced_junction(mut scheduled: ScheduledDomain) -> ScheduledDomain {
    let junction = scheduled
        .schedule
        .nodes
        .values_mut()
        .find(|node| node.kind() == ModelKind::Junction)
        .expect("the test domain schedules a junction");
    let Model::Junction(config) = junction.config.as_mut() else {
        panic!("a junction node holds a junction");
    };
    config.mode = AckMode::Detached;
    scheduled
}

/// `scheduled` with the parametrizer's partition `unit` owned by `owner`.
pub(super) fn with_partition_on(
    mut scheduled: ScheduledDomain,
    unit: Unit,
    owner: ClusterNodeName,
) -> ScheduledDomain {
    let placed = scheduled
        .placement
        .unit_mut(&NodeUnitRef::new(parametrizer_node(), unit))
        .expect("the parametrizer is scheduled as the partition");
    placed.primary_node = Some(owner.clone());
    placed.assigned_nodes = vec![owner];
    scheduled
}

/// The tenants whose branch lies in `current` under the count `to` and lay in `previous` under
/// `from`.
pub(super) fn moved_tenants(
    from: ResolvedParametrizerPartitions,
    previous: Unit,
    to: ResolvedParametrizerPartitions,
    current: Unit,
) -> impl Iterator<Item = BranchKey> {
    (0..10_000_u32)
        .map(|index| tenant(&format!("tenant-{index}")))
        .filter(move |key| {
            let seed = key.partition_seed();
            from.unit_of(seed) == previous && to.unit_of(seed) == current
        })
}

/// One of [`moved_tenants`].
fn moved_tenant(
    from: ResolvedParametrizerPartitions,
    previous: Unit,
    to: ResolvedParametrizerPartitions,
    current: Unit,
) -> BranchKey {
    moved_tenants(from, previous, to, current)
        .next()
        .expect("some tenant of ten thousand moves between the two partitions")
}

/// The branch of tenant `name` as a record of the topic's partition `partition` names it in
/// `epoch`.
pub(super) fn inherited_tenant(
    name: &str,
    partition: u32,
    epoch: &ParametrizerPartitionEpoch,
) -> BranchKey {
    let partition = ExternalPartition::new(partition);
    BranchKey::from_inherited_fields(
        [(named("tenant"), RuntimeValue::String(name.to_owned()))],
        InheritedPartitionOrigin {
            partition,
            epoch: epoch.number,
            unit: epoch.partitions.unit_of(partition.seed()),
        },
    )
    .assured("one field forms a branch key")
}

/// Lets everything else a test runs beside the caller go on until it waits.
pub(super) async fn let_others_wait() {
    for _ in 0..32 {
        yield_now().await;
    }
}

/// Whether `owner` still executes in a partition transition, or keeps anything only one needs.
fn in_transition(owner: &ParametrizerPartition) -> bool {
    owner.transition.is_some()
}

impl Runtime {
    /// Installs the service of `parametrizer`'s partition `unit` in `domain`, in the count that
    /// `epoch` began, as this node, `owner`, owns it, with an empty registry of up to 64 branches.
    pub(in crate::runtime) fn install_test_owned_branch_partition_of_epoch(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        epoch: PartitionEpochNumber,
        owner: ClusterNodeName,
    ) -> TestBranchPartition {
        let subject = BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: parametrizer.clone(),
            unit,
            epoch,
        };
        let registry = ParametrizerPartition::new(
            subject.clone(),
            Some(nonzero!(64usize)),
            Duration::from_secs(3600),
            Vec::new(),
            tenant_order(),
            CheckpointLineage::new(1).into(),
        );
        self.install_test_partition_service(subject, Some(registry), owner)
    }

    /// Installs the service of `parametrizer`'s partition `transition.unit` in `domain` with an
    /// active partition count transition, matching how production `install.rs` constructs a
    /// partition service while a partition count change is open.
    pub(in crate::runtime) fn install_test_owned_branch_partition_in_transition(
        &self,
        domain: &DomainName,
        transition: UnitPartitionTransition,
        owner: ClusterNodeName,
    ) -> TestBranchPartition {
        let subject = BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: transition.parametrizer.clone(),
            unit: transition.unit,
            epoch: transition.epoch,
        };
        let registry = ParametrizerPartition::new(
            subject.clone(),
            Some(nonzero!(64usize)),
            Duration::from_secs(3600),
            Vec::new(),
            tenant_order(),
            CheckpointLineage::new(1).into(),
        );
        let former = self.views_before(&subject, Some(&transition));
        let service = ParametrizerPartitionService::new(
            subject.clone(),
            Some(registry),
            owner,
            tenant_order(),
            self.next_branch_place_request(),
            self.test_partition_clock(&subject.domain),
            ServiceOrigin {
                partitioning: transition.current,
                transition: Some(transition),
                former,
                ..ServiceOrigin::on(self, &subject)
            },
        );
        self.install_partition_service(&service);
        TestBranchPartition { service }
    }
}

// Only the tests of resets that meet a claim use it, and a Shuttle build has none of them.
#[cfg(not(feature = "shuttle"))]
impl TestBranchPartition {
    /// Has the owner on this node go on with `branches`, each in the lifetime it is given with, as
    /// an owner does with what it stored, and gives this node's view the whole table.
    pub(in crate::runtime) async fn restore(
        &self,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) {
        let mut guard = self.service.owner.lock().await;
        let owner = guard
            .as_mut()
            .expect("the test partition is owned by this node");
        let mut version = owner.registry.version();
        for (key, incarnation) in branches {
            owner.restore_entry(
                ordered(&key),
                at(0),
                incarnation,
                BranchWasmStates::none(),
                None,
            );
            // The decision that began a lifetime gave it its number, so the owner decided at least
            // that much.
            version = version.max(incarnation);
        }
        owner.registry.set_version(version);
        owner.table.version = version;
        self.service
            .replace_from_owner(owner, &FormerViews::default());
    }

    /// Has the owner on this node end each of its branches whose lifetime has passed by `now`, and
    /// gives this node's view both the drain and the removal publications.
    pub(in crate::runtime) async fn expire_at(&self, now: Timestamp) {
        let mut owner = self.service.owner.lock().await;
        let (draining, ended) = owner
            .as_mut()
            .expect("the unit's node owns the partition")
            .expire_publications(now);
        if let Some(draining) = draining {
            assert!(
                self.service.publish(&draining, &FormerViews::default()),
                "the owner's drain decision applies to the table it published"
            );
        }
        let ended = ended.expect("the partition has branches to end");
        assert!(
            self.service.publish(&ended, &FormerViews::default()),
            "the owner's decision applies to the table it published"
        );
    }
}

/// One node that applies the test domain's schedules as the control plane does.
pub(super) struct TestNode {
    pub(super) runtime: Runtime,
}

impl TestNode {
    pub(super) async fn start() -> Self {
        Self::start_over(test_interconnect("test", &local()).await).await
    }

    /// [`Self::start`] over `transport`, which a test gives this node when it also runs others of
    /// the cluster. None of them is alive at first.
    pub(super) async fn start_over(transport: Transport) -> Self {
        Self::start_in(Runtime::default(), transport).await
    }

    /// [`Self::start_over`] in `runtime`, whose settings a test chose.
    pub(super) async fn start_in(runtime: Runtime, transport: Transport) -> Self {
        attach_loopback_cluster_over(&runtime, &local(), transport).await;
        runtime.sync_domains(&BTreeMap::from([(
            domain("default"),
            unpaced_domain_state("default"),
        )]));
        let node = Self { runtime };
        node.transport()
            .replace_live_nodes(&BTreeSet::from([local()]));
        node
    }

    /// The transport of this node's cluster, in which no other node is alive unless a test has it
    /// so.
    pub(super) fn transport(&self) -> Transport {
        let dispatcher = self
            .runtime
            .inner
            .remote_dispatcher
            .load_full()
            .expect("the test node joined its loopback cluster");
        dispatcher.interconnect.clone()
    }

    /// Applies `scheduled` and leaves the partitions' own scans and claims running.
    pub(super) async fn apply_and_maintain(&self, scheduled: &ScheduledDomain) {
        self.runtime
            .apply_cluster_schedule(&local(), &ClusterSchedule::from_iter([scheduled.clone()]))
            .await
            .assured("the test schedule applies");
    }

    /// Applies `scheduled`, then ends the partitions' own scans and claims, so that a branch moves
    /// or leaves only where a test has it do so.
    pub(super) async fn apply(&self, scheduled: &ScheduledDomain) {
        self.apply_and_maintain(scheduled).await;
        self.end_maintenance();
    }

    /// Ends the scans and claims the installed partitions run by themselves.
    pub(super) fn end_maintenance(&self) {
        for service in self.runtime.inner.parametrizer_partitions.all().values() {
            drop(service.maintenance.lock().take());
        }
    }

    /// Starts partition `unit` again from the registry its owner stored, as this node does when it
    /// runs again. Whatever else the owner knew is gone. No scan or claim of a partition runs by
    /// itself afterwards.
    pub(super) async fn restart_partition(&self, unit: Unit) {
        self.end_partition(unit);
        self.reschedule(|_| true).await;
    }

    /// [`Self::restart_partition`] while this node applies no schedule, so that no other partition
    /// hears of it.
    pub(super) async fn restart_partition_alone(&self, unit: Unit) {
        self.end_partition(unit);
        self.reschedule(|reached| reached == unit).await;
    }

    fn end_partition(&self, unit: Unit) {
        self.runtime
            .inner
            .parametrizer_partitions
            .remove(&partition_key(&self.service(unit).subject));
    }

    /// Applies the domain's schedule again to the partitions that `reaches` names. An installed one
    /// goes on, as under a new schedule that leaves it here, and any other starts from what is stored
    /// of it. No scan or claim of a partition runs by itself afterwards.
    pub(super) async fn reschedule(&self, reaches: impl Fn(Unit) -> bool) {
        let mut left_alone = BTreeSet::new();
        for (key, service) in self.runtime.inner.parametrizer_partitions.all().iter() {
            if !reaches(service.subject.unit) {
                left_alone.insert(key.clone());
            }
        }
        let revision = self
            .runtime
            .inner
            .executions
            .get(&domain("default"))
            .assured("this node runs the domain")
            .revision
            .clone();
        self.runtime
            .install_parametrizer_partitions_except(
                &domain("default"),
                &revision,
                &local(),
                &left_alone,
            )
            .await
            .assured("this node installs the partitions again");
        self.end_maintenance();
    }

    /// A copy of the registry partition `unit` has now.
    pub(super) async fn copy_registry(&self, unit: Unit) -> PersistedRuntimeStateEntry {
        self.owner(unit, |owner| owner.registry_checkpoint())
            .await
            .assured("a registry of a few branches encodes")
    }

    /// Leaves this node `older` as all it has of partition `unit`'s registry, a copy from before the
    /// partition's last changes. A node that takes a partition over can have such a copy, and so can
    /// one whose host lost power.
    pub(super) async fn keep_older_registry(&self, unit: Unit, older: PersistedRuntimeStateEntry) {
        let version = self.owner(unit, |owner| owner.registry.version()).await;
        keep_registry(
            &self.runtime,
            unit,
            PersistedRuntimeStateEntry {
                // An owner that starts from it is never behind what the partition published.
                lsm: version
                    .checked_add(1)
                    .assured("a test changes a registry a handful of times"),
                ..older
            },
        );
    }

    /// [`Self::restart_partition`] once the partition's regular save stored its registry. Before
    /// that, no key is stored that was only placed.
    pub(super) async fn save_and_restart_partition(&self, unit: Unit) {
        let saved = self
            .owner(unit, |owner| self.runtime.persist_partition_registry(owner))
            .await
            .assured("this node stores the registry");
        assert_eq!(saved, RegistrySave::Stored);
        self.restart_partition(unit).await;
    }

    /// Ends the owner of partition `unit`, as the end of this node's process does. The node keeps
    /// the registry the owner stored.
    pub(super) async fn stop_partition(&self, unit: Unit) {
        let partition = partition_key(&self.service(unit).subject);
        self.runtime
            .retire_parametrizer_partition_service(&partition, true)
            .await;
    }

    /// Starts the partitions of `scheduled` that this node does not run.
    pub(super) async fn start_partitions(&self, scheduled: &ScheduledDomain) {
        let revision = ExecutionRevision::from_scheduled(scheduled)
            .assured("the test schedule forms a complete revision");
        self.runtime
            .install_parametrizer_partitions(&domain("default"), &revision, &local())
            .await
            .assured("the node installs its partitions");
    }

    /// Ends the services this node kept for nodes still running the revision before the applied one,
    /// as the cluster's activation does.
    pub(super) async fn activate(&self) {
        self.runtime
            .retire_previous_parametrizer_partitions(None)
            .await;
    }

    /// The partitions of `by_tenant` this node has a service installed for.
    fn installed_partitions(&self) -> BTreeSet<Unit> {
        let mut units = BTreeSet::new();
        for key in self.runtime.inner.parametrizer_partitions.all().keys() {
            units.insert(key.unit);
        }
        units
    }

    /// The partitions whose service this node set aside for requests of the previous revision.
    fn partitions_set_aside(&self) -> BTreeSet<Unit> {
        let mut units = BTreeSet::new();
        let set_aside = self.runtime.inner.previous_parametrizer_partitions.all();
        for (key, _) in set_aside.keys() {
            units.insert(key.unit);
        }
        units
    }

    /// The service this node installed for partition `unit`.
    pub(super) fn service(&self, unit: Unit) -> Arc<ParametrizerPartitionService> {
        self.runtime
            .inner
            .parametrizer_partitions
            .get(&DomainNodeUnitRef::new(
                parametrizer_node().in_domain(&domain("default")),
                unit,
            ))
            .expect("this node has the partition's service installed")
    }

    /// Runs `read` on the owner of partition `unit`, which this node installed.
    pub(super) async fn owner<T>(
        &self,
        unit: Unit,
        read: impl FnOnce(&mut ParametrizerPartition) -> T,
    ) -> T {
        let service = self.service(unit);
        let mut guard = service.owner.lock().await;
        read(guard.as_mut().expect("this node owns the partition"))
    }

    /// Whether partition `unit` holds the branch of `key`.
    pub(super) async fn holds(&self, unit: Unit, key: &BranchKey) -> bool {
        self.owner(unit, |owner| owner.registry.contains_key(key))
            .await
    }

    /// The installed partitions whose owner still executes in a transition.
    async fn partitions_in_transition(&self) -> BTreeSet<Unit> {
        let mut units = BTreeSet::new();
        for unit in self.installed_partitions() {
            if self.owner(unit, |owner| in_transition(owner)).await {
                units.insert(unit);
            }
        }
        units
    }

    /// Asks the partition's owner for the branch of a first record of `key`, as an entry point of
    /// this node does.
    pub(super) async fn place(
        &self,
        key: &BranchKey,
        accepted_at: Timestamp,
    ) -> error_stack::Result<u64, BranchOwnershipError> {
        self.runtime
            .place_entrypoint_branch(&domain("default"), &by_tenant(), key, accepted_at, 1)
            .await
    }

    /// Reports a record of `key`, whose branch partition `unit` holds, as an entry point that
    /// already knows the branch does.
    pub(super) async fn report(&self, unit: Unit, key: &BranchKey, accepted_at: Timestamp) {
        let incarnation = self
            .owner(unit, |owner| owner.registry.incarnation_of(key))
            .await
            .expect("the partition holds the branch");
        let answer = self
            .runtime
            .answer_branch_ownership(
                &local(),
                BranchOwnershipRequest::Report {
                    subject: self.service(unit).subject.clone(),
                    key: BranchKey::to_remote_key(&Some(key.clone())),
                    incarnation,
                    accepted_at,
                },
            )
            .await;
        assert_eq!(answer, Ok(BranchOwnershipAnswer::Reported));
    }

    /// Brings every follower of partition `unit` to its owner's table, as the owner's maintenance
    /// does.
    pub(super) async fn bring_followers_up_to_date(&self, unit: Unit) {
        let service = self.service(unit);
        let mut guard = service.owner.lock().await;
        let owner = guard.as_mut().expect("this node owns the partition");
        let former = self.runtime.former_views(&service);
        service
            .publish_table(owner, None, &former, &self.runtime)
            .await
            .expect("every follower takes the owner's table");
    }

    /// Has partition `unit` take over the keys others hold for it, as its maintenance does once
    /// every follower has the owner's table.
    pub(super) async fn take_keys_over(&self, unit: Unit) {
        self.bring_followers_up_to_date(unit).await;
        self.run_takeover(unit).await;
    }

    /// Runs one takeover pass of partition `unit`, retiring any already-finished forget worker
    /// before looking for work, as the partition's maintenance does.
    async fn run_takeover(&self, unit: Unit) {
        let service = self.service(unit);
        let clock = self
            .runtime
            .domain_clock_lifecycle(&domain("default"))
            .assured("this node has the domain");
        self.runtime
            .finish_queued_partition_forgets_for_test(&service, &clock)
            .await;
        self.runtime.claim_moved_keys(&service, &clock).await;
        self.runtime
            .finish_queued_partition_forgets_for_test(&service, &clock)
            .await;
    }

    /// Gives partition `unit` one follower. It takes the owner's table as it is now, then hears
    /// whatever else the owner tells it and answers none of it.
    async fn follow_silently(&self, unit: Unit) -> SilentFollower {
        let transport = self.transport();
        transport.register_outbound_target(local(), NodeEndpoint::from(transport.local_addr()));
        let follower = SilentFollower::default();
        transport
            .register_handler::<BranchPublicationRequest, _, _>({
                let follower = follower.clone();
                move |_context, news| {
                    let follower = follower.clone();
                    async move { follower.take(news).await }
                }
            })
            .assured("the test node hears partition owners in this one place");
        self.owner(unit, |owner| {
            owner.followers = PartitionFollowers::new([local()]);
        })
        .await;
        self.bring_followers_up_to_date(unit).await;
        follower.silent.store(true, Ordering::SeqCst);
        follower
    }

    /// Leaves this node the registry that a later owner of partition `unit` formed, as the replica
    /// of that owner holds it. The partition's service here has yet to end.
    fn keep_later_owners_registry(&self, unit: Unit) {
        keep_registry(
            &self.runtime,
            unit,
            PersistedRuntimeStateEntry {
                lineage: CheckpointLineage::new(11),
                ..branch_lifecycle_snapshot(1, &[])
            },
        );
    }

    /// How many live branches of `by_tenant` this node reports.
    pub(super) fn reported_branches(&self) -> u64 {
        let metrics = self.runtime.inner.metrics.prometheus_text();
        let sample = metrics
            .lines()
            .find(|line| line.starts_with("nervix_branches{"))
            .expect("the parametrizer reports its branches");
        let (_, count) = sample
            .rsplit_once(' ')
            .expect("a sample ends with its value");
        count.parse().assured("a branch count is a whole number")
    }

    /// The branches the units of `epoch` still publish as held outside their partition.
    pub(super) fn pending(&self, epoch: &ParametrizerPartitionEpoch) -> u64 {
        let mut pending = 0_u64;
        for unit in self.runtime.partition_transition_holdings(
            &domain("default"),
            &by_tenant(),
            epoch.number,
        ) {
            let held = unit
                .counts
                .pending()
                .assured("a test unit holds a handful of keys");
            pending = pending
                .checked_add(held)
                .assured("a test unit holds a handful of keys");
        }
        pending
    }

    /// Has this node answer what a claimant asks a former partition.
    pub(super) async fn ask(
        &self,
        request: PartitionTransitionRequest,
    ) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
        self.runtime.answer_partition_transition(request).await
    }
}

/// Leaves the node of `runtime` `registry` as the newest one it has of partition `unit`.
pub(super) fn keep_registry(runtime: &Runtime, unit: Unit, registry: PersistedRuntimeStateEntry) {
    let placement = runtime
        .owner_state_placement_for_unit(
            &domain("default"),
            RuntimeStateKind::BranchLru,
            ModelKind::Parametrizer,
            ModelName::from(&by_tenant()),
            unit,
            None,
        )
        .assured("the installed schedule places the partition's registry");
    runtime
        .replicated_branch_lifecycle(&placement)
        .publish(registry);
}

/// What a follower answers that has the table `news` brings.
pub(super) fn takes_the_table_of(news: &BranchPublicationRequest) -> BranchPublicationResponse {
    let version = match news {
        BranchPublicationRequest::Publish(change) => change.version,
        BranchPublicationRequest::ReplaceTable { version, .. } => *version,
    };
    BranchPublicationResponse {
        result: Ok(HeldBranchTable {
            version: Some(version),
        }),
    }
}

/// A follower that hears what its partition's owner tells it. While it is silent it never answers.
#[derive(Clone, Default)]
struct SilentFollower {
    silent: Arc<AtomicBool>,
    heard: Arc<Notify>,
}

impl SilentFollower {
    /// Answers `news` with the table it brings, unless this follower is silent.
    async fn take(&self, news: BranchPublicationRequest) -> BranchPublicationResponse {
        if self.silent.load(Ordering::SeqCst) {
            self.heard.notify_one();
            std::future::pending::<()>().await;
        }
        takes_the_table_of(&news)
    }

    /// From now on this follower takes whatever its partition's owner tells it.
    fn answer_again(&self) {
        self.silent.store(false, Ordering::SeqCst);
    }

    /// Runs `request` until it tells this follower something, and ends it there, as when the node
    /// that made it stops. Returns the answer of a request that had nothing to tell.
    async fn cut_short<T>(&self, request: impl Future<Output = T>) -> Option<T> {
        timeout(HANG_GUARD, async {
            nervix_primitives::select! {
                answer = request => Some(answer),
                () = self.heard.notified() => None,
            }
        })
        .await
        .expect("a request answers unless it waits for its partition's follower")
    }
}

/// A key that a change of the partition count gives to another partition, while its former partition
/// still holds the branch.
pub(super) struct KeyToMove {
    pub(super) key: BranchKey,
    pub(super) holder: Unit,
    pub(super) claimant: Unit,
    pub(super) epoch: ParametrizerPartitionEpoch,
}

impl KeyToMove {
    /// Starts a node whose partition 1 holds the key's branch, then grows the parametrizer from
    /// four partitions to eight, which gives the key to partition 5.
    pub(super) async fn start() -> (TestNode, Self) {
        let node = TestNode::start().await;
        let [moving] = Self::start_on(&node, [(1, 5)], scheduled).await;
        (node, moving)
    }

    /// Has `node` hold the branch of one key for each of `moves`, in the first partition it names,
    /// then grows the parametrizer from four partitions to eight, which gives the key to the
    /// second one. `schedule` is the domain `node` runs in an epoch.
    pub(super) async fn start_on<const KEYS: usize>(
        node: &TestNode,
        moves: [(u32, u32); KEYS],
        schedule: impl Fn(&ParametrizerPartitionEpoch) -> ScheduledDomain,
    ) -> [Self; KEYS] {
        let (from, to) = (direct(4), direct(8));
        let epoch = changed_epoch(from, to);
        let moving = moves.map(|(holder, claimant)| {
            let (holder, claimant) = (Unit::partition(holder), Unit::partition(claimant));
            Self {
                key: moved_tenant(from, holder, to, claimant),
                holder,
                claimant,
                epoch: epoch.clone(),
            }
        });
        node.apply(&schedule(&first_epoch(from))).await;
        for moved in &moving {
            node.place(&moved.key, at(1))
                .await
                .assured("the partition places a key of its own");
        }
        node.apply(&schedule(&epoch)).await;
        node.activate().await;
        moving
    }

    /// Starts a node whose partition 1 holds the branch of `acme`, then grows the parametrizer's
    /// topic from four partitions to eight. The key's new records arrive in partition 5.
    pub(super) async fn start_inherited() -> (TestNode, Self) {
        let node = TestNode::start().await;
        let moving = Self::start_inherited_on(&node, scheduled).await;
        (node, moving)
    }

    /// [`Self::start_inherited`] on `node`. `schedule` is the domain it runs in an epoch.
    pub(super) async fn start_inherited_on(
        node: &TestNode,
        schedule: impl Fn(&ParametrizerPartitionEpoch) -> ScheduledDomain,
    ) -> Self {
        let before = first_epoch(inherited(4));
        let epoch = changed_epoch(inherited(4), inherited(8));
        node.apply(&schedule(&before)).await;
        node.place(&inherited_tenant("acme", 1, &before), at(1))
            .await
            .assured("the partition places a key of its own");
        node.apply(&schedule(&epoch)).await;
        node.activate().await;
        Self {
            key: inherited_tenant("acme", 5, &epoch),
            holder: Unit::partition(1),
            claimant: Unit::partition(5),
            epoch,
        }
    }

    /// The key as an older record names it, which still arrives from the former partition of a
    /// grown topic.
    pub(super) fn named_by_an_older_record(&self) -> BranchKey {
        inherited_tenant("acme", 1, &self.epoch)
    }

    fn claim_subject(&self) -> PartitionClaimSubject {
        PartitionClaimSubject {
            domain: domain("default"),
            entity: parametrizer_node(),
            epoch: self.epoch.number,
            holder: self.holder,
            claimant: self.claimant,
        }
    }

    /// The claimant's request to release the key.
    pub(super) fn release(&self) -> PartitionTransitionRequest {
        PartitionTransitionRequest::Release {
            subject: self.claim_subject(),
            key: BranchKey::to_remote_key(&Some(self.key.clone())),
            time: PartitionReleaseTime::WorkFinished,
        }
    }

    /// The claimant's request to forget the key.
    fn forget(&self) -> PartitionTransitionRequest {
        PartitionTransitionRequest::Forget {
            subject: self.claim_subject(),
            keys: vec![PartitionCatalogKey::from(&self.key)],
            confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
        }
    }

    /// Asserts that the former partition keeps the branch while the claimant, which took it over,
    /// has followers that may not know it there.
    pub(super) async fn stays_while_a_follower_may_not_know_it(&self, node: &TestNode) {
        node.run_takeover(self.claimant).await;
        assert!(
            node.holds(self.holder, &self.key).await,
            "a follower may not have seen the branch in its new partition yet"
        );
    }

    /// Asserts that the former partition forgets the branch once every follower of the claimant
    /// knows it there.
    pub(super) async fn moves_once_every_follower_knows_it(&self, node: &TestNode) {
        node.take_keys_over(self.claimant).await;
        assert!(
            !node.holds(self.holder, &self.key).await,
            "every follower has seen the branch in its new partition"
        );
        assert_eq!(
            node.pending(&self.epoch),
            0,
            "no partition holds a key to move"
        );
        assert_eq!(
            node.reported_branches(),
            1,
            "the branch counts in its new partition"
        );
    }
}

/// A retirement alone changes every kept owner in place, which is how a running domain receives
/// one. The owner's transition ends with it, and so does what it publishes for claimants.
#[nervix_primitives::test]
async fn a_retirement_ends_the_transition_of_every_kept_owner() {
    for (from, to) in [(direct(4), direct(8)), (inherited(4), inherited(8))] {
        let epoch = changed_epoch(from, to);
        let moving = scheduled(&epoch);
        let node = TestNode::start().await;
        node.apply(&moving).await;
        let units = to.units().into_iter().collect::<BTreeSet<_>>();
        assert_eq!(
            node.partitions_in_transition().await,
            units,
            "every partition begins its part of the change from {from:?} to {to:?}"
        );

        node.apply(&moving.with_partition_transition_retired(&by_tenant()))
            .await;

        assert_eq!(
            node.installed_partitions(),
            units,
            "every partition stays on its node"
        );
        assert_eq!(
            node.partitions_in_transition().await,
            BTreeSet::new(),
            "no partition keeps the retired change from {from:?} to {to:?}"
        );
        assert!(
            node.runtime
                .partition_transition_holdings(&domain("default"), &by_tenant(), epoch.number)
                .is_empty(),
            "no partition publishes holdings of a retired change"
        );
    }
}

/// A revision that also replaces an entity installs the partition services again before it retires
/// the transition. The owners it keeps leave the transition there too.
#[nervix_primitives::test]
async fn a_retirement_beside_an_entity_swap_ends_the_transition_of_every_kept_owner() {
    for (from, to) in [(direct(4), direct(8)), (inherited(4), inherited(8))] {
        let moving = scheduled(&changed_epoch(from, to));
        let node = TestNode::start().await;
        node.apply(&moving).await;

        node.apply(&with_replaced_junction(
            moving.with_partition_transition_retired(&by_tenant()),
        ))
        .await;

        assert_eq!(
            node.partitions_in_transition().await,
            BTreeSet::new(),
            "no partition keeps the retired change from {from:?} to {to:?}"
        );
    }
}

/// A partition whose owner moves after the retirement starts outside the change. The partitions
/// that stayed place a new key without asking it for one the previous count would have put there.
#[nervix_primitives::test]
async fn a_new_key_is_placed_after_a_retirement_though_its_former_partition_moved() {
    let former = Unit::partition(1);
    for (from, to) in [(direct(4), direct(8)), (inherited(4), inherited(8))] {
        let epoch = changed_epoch(from, to);
        let retired = scheduled(&epoch).with_partition_transition_retired(&by_tenant());
        let node = TestNode::start().await;
        node.apply(&scheduled(&epoch)).await;
        node.apply(&retired).await;
        node.apply(&with_partition_on(retired.clone(), former, elsewhere()))
            .await;
        node.apply(&retired).await;

        let key = if to.is_inherited() {
            inherited_tenant("acme", 5, &epoch)
        } else {
            moved_tenant(from, former, to, Unit::partition(5))
        };
        if let Err(error) = node.place(&key, at(1)).await {
            panic!("the change from {from:?} to {to:?} still refuses a new key: {error:#}");
        }
        assert!(
            node.owner(Unit::partition(5), |owner| owner
                .registry
                .contains_key(&key))
                .await
        );
    }
}

/// With inherited partitions, every key counts as possibly elsewhere while a change runs. Once it
/// retired, an idle branch leaves when its lifetime passes, as it did before the change.
#[nervix_primitives::test]
async fn an_idle_inherited_branch_expires_once_its_transition_retired() {
    let epoch = changed_epoch(inherited(4), inherited(8));
    let moving = scheduled(&epoch);
    let node = TestNode::start().await;
    node.apply(&moving).await;
    let acme = inherited_tenant("acme", 5, &epoch);
    node.place(&acme, at(1_000))
        .await
        .assured("the partition places a key of its own");
    node.apply(&moving.with_partition_transition_retired(&by_tenant()))
        .await;

    node.owner(Unit::partition(5), |owner| {
        let last_moment = at(1_000)
            .checked_add(TTL - Duration::from_millis(1))
            .assured("the test instants fit");
        assert!(
            owner.expire(last_moment).is_none(),
            "a branch stays for its whole lifetime"
        );
        let passed = at(1_000).checked_add(TTL).assured("the test instants fit");
        let removal = owner
            .expire(passed)
            .expect("an idle branch leaves once its lifetime passed");
        assert_eq!(removal.changes.len(), 1);
        assert_eq!(removal.changes[0].kind, BranchDecisionKind::Remove);
        assert!(!owner.registry.contains_key(&acme));
    })
    .await;
}

/// A key the topic held before it grew, and that receives nothing more, is confirmed nowhere and
/// claimed by no one. A record of it may still be on its way through a partition whose reader is
/// only starting, so its idle time counts from the change on. Then its lifetime ends in the
/// partition that holds it, and nothing of it keeps the change open.
#[nervix_primitives::test]
async fn an_idle_inherited_branch_expires_during_its_transition_and_lets_it_settle() {
    let before = first_epoch(inherited(4));
    let epoch = changed_epoch(inherited(4), inherited(8));
    let node = TestNode::start().await;
    node.apply(&scheduled(&before)).await;
    let acme = inherited_tenant("acme", 1, &before);
    node.place(&acme, at(1_000))
        .await
        .assured("the partition places a key of its own");

    node.apply(&scheduled(&epoch)).await;
    assert_eq!(
        node.pending(&epoch),
        1,
        "the key the topic held before it grew may lie anywhere now"
    );
    node.owner(Unit::partition(1), |owner| {
        let first_scan = lifetimes_after(at(1_000), 1);
        let passed = lifetimes_after(first_scan, 1);
        let last_moment = passed
            .checked_sub(Duration::from_millis(1))
            .assured("the test instants fit");
        for scan in [first_scan, last_moment] {
            assert!(
                owner.expire(scan).is_none(),
                "a record of the key may wait in its new partition"
            );
        }
        let removal = owner
            .expire(passed)
            .expect("an idle branch leaves the partition that holds it");
        assert_eq!(removal.changes.len(), 1);
        assert_eq!(removal.changes[0].kind, BranchDecisionKind::Remove);
        assert!(!owner.registry.contains_key(&acme));
    })
    .await;
    assert_eq!(
        node.pending(&epoch),
        0,
        "an expired key no longer keeps the change open"
    );
}

/// Nodes retire a change one after another. An owner that already left it tells a claimant that is
/// still in it that it holds nothing for it, rather than refusing, so the claimant's record is not
/// held back; and the claimant's steps change nothing the owner decided since.
#[nervix_primitives::test]
async fn an_owner_that_ended_its_transition_holds_nothing_for_a_late_claimant() {
    for (from, to) in [(direct(4), direct(8)), (inherited(4), inherited(8))] {
        let epoch = changed_epoch(from, to);
        let moving = scheduled(&epoch);
        let node = TestNode::start().await;
        node.apply(&moving).await;
        node.apply(&moving.with_partition_transition_retired(&by_tenant()))
            .await;
        let holder = Unit::partition(1);
        let claimant = Unit::partition(5);
        let (kept, demanded) = if to.is_inherited() {
            // The same tenant's records arrive from two partitions of the topic, so each partition
            // has a branch of its own for it.
            (
                inherited_tenant("acme", 1, &epoch),
                inherited_tenant("acme", 5, &epoch),
            )
        } else {
            (
                moved_tenant(from, holder, to, holder),
                moved_tenant(from, holder, to, claimant),
            )
        };
        node.place(&kept, at(1))
            .await
            .assured("the partition places a key of its own");

        let subject = PartitionClaimSubject {
            domain: domain("default"),
            entity: parametrizer_node(),
            epoch: epoch.number,
            holder,
            claimant,
        };
        let located = node
            .ask(PartitionTransitionRequest::Locate {
                subject: subject.clone(),
                fingerprint: demanded.fingerprint(),
            })
            .await;
        assert_eq!(located, Ok(PartitionTransitionAnswer::Located(None)));
        let catalog = node
            .ask(PartitionTransitionRequest::CatalogShard {
                subject: subject.clone(),
                after: None,
            })
            .await;
        let Ok(PartitionTransitionAnswer::CatalogShard(shard)) = catalog else {
            panic!("the owner did not answer the claimant's catalog: {catalog:?}");
        };
        assert!(shard.keys.is_empty());
        assert_eq!(shard.next, None);
        let released = node
            .ask(PartitionTransitionRequest::Release {
                subject: subject.clone(),
                key: BranchKey::to_remote_key(&Some(demanded.clone())),
                time: PartitionReleaseTime::WorkFinished,
            })
            .await;
        assert_eq!(
            released,
            Ok(PartitionTransitionAnswer::Claim(
                PartitionClaimOutcome::NotHeld
            ))
        );
        let forgotten = node
            .ask(PartitionTransitionRequest::Forget {
                subject,
                keys: vec![PartitionCatalogKey::from(&demanded)],
                confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
            })
            .await;
        assert_eq!(forgotten, Ok(PartitionTransitionAnswer::Forgotten));

        node.owner(holder, |owner| {
            assert_eq!(owner.registry.len(), 1);
            assert!(
                owner
                    .table
                    .entry(&kept)
                    .is_some_and(|entry| entry.is_living()),
                "a late claim takes nothing the owner placed"
            );
        })
        .await;
    }
}

/// Growing from four partitions to six moves keys both ways between partitions 0 and 2. Each may
/// ask the other for a key while the other asks it, and neither waits for the other's own question
/// to end before it answers.
#[nervix_primitives::test]
async fn two_partitions_that_ask_each_other_for_a_key_both_place_it() {
    let (from, to) = (direct(4), direct(6));
    let (first, second) = (Unit::partition(0), Unit::partition(2));
    let into_first = moved_tenant(from, second, to, first);
    let into_second = moved_tenant(from, first, to, second);
    let node = TestNode::start().await;
    node.apply(&scheduled(&changed_epoch(from, to))).await;

    // The second partition stays busy until both of its visitors wait: the request for its own new
    // key, and behind it the first partition's question.
    let service = node.service(second);
    let busy = service.owner.lock().await;
    let release = async move {
        let_others_wait().await;
        drop(busy);
    };
    let (placed_second, placed_first, ()) = timeout(HANG_GUARD, async {
        tokio::join!(
            node.place(&into_second, at(1)),
            node.place(&into_first, at(1)),
            release
        )
    })
    .await
    .expect("two partitions that ask each other for a key never wait for each other");

    placed_second.assured("the second partition places its new key");
    placed_first.assured("the first partition places its new key");
}

/// A partition also takes its keys over with no record asking for them. Two partitions that trade
/// keys do so at the same time, and each finishes in one pass.
#[nervix_primitives::test]
async fn two_partitions_that_trade_keys_each_take_them_over_in_one_pass() {
    let (from, to) = (direct(4), direct(6));
    let (first, second) = (Unit::partition(0), Unit::partition(2));
    let into_first = moved_tenant(from, second, to, first);
    let into_second = moved_tenant(from, first, to, second);
    let epoch = changed_epoch(from, to);
    let node = TestNode::start().await;
    node.apply(&scheduled(&first_epoch(from))).await;
    for key in [&into_first, &into_second] {
        node.place(key, at(1))
            .await
            .assured("the partition places a key of its own");
    }
    node.apply(&scheduled(&epoch)).await;
    assert_eq!(node.pending(&epoch), 2, "the change moves both keys");

    timeout(HANG_GUARD, async {
        tokio::join!(node.take_keys_over(first), node.take_keys_over(second))
    })
    .await
    .expect("two partitions that trade keys never wait for each other");

    for (unit, key) in [(first, &into_first), (second, &into_second)] {
        node.owner(unit, |owner| {
            assert_eq!(owner.registry.len(), 1, "the other key left the partition");
            assert!(owner.registry.contains_key(key));
        })
        .await;
    }
    assert_eq!(node.pending(&epoch), 0, "no partition holds a key to move");
}

/// A follower that sees a branch leave its former partition, and has yet to see it in the new one,
/// takes it for gone and drops its state. The request that asks for a key can end while its
/// partition still tells the followers about the branch it took over, as when the entry point
/// stops. So the former partition keeps the branch until maintenance has brought every follower up
/// to date.
#[nervix_primitives::test]
async fn a_claim_cut_short_while_it_tells_followers_leaves_the_branch_with_its_former_partition() {
    let (node, moving) = KeyToMove::start().await;

    let follower = node.follow_silently(moving.claimant).await;
    let placed = follower.cut_short(node.place(&moving.key, at(2))).await;
    assert!(
        placed.is_none(),
        "the partition answers before its follower knows the branch: {placed:?}"
    );

    moving.stays_while_a_follower_may_not_know_it(&node).await;
    follower.answer_again();
    moving.moves_once_every_follower_knows_it(&node).await;
}

/// The node of a partition's owner has a branch in its table before any follower hears of it. The
/// unit that takes the branch over may restore on such a follower next, so a holder on this node may
/// not offer it before the round that tells the followers is over, whatever ended that round.
#[nervix_primitives::test]
async fn the_owners_node_announces_a_branch_only_once_the_round_about_it_is_over() {
    let (node, moving) = KeyToMove::start().await;
    let follower = node.follow_silently(moving.claimant).await;
    let transition = node
        .owner(moving.holder, |owner| {
            owner
                .transition
                .as_ref()
                .map(|transition| transition.unit.clone())
        })
        .await
        .expect("the former partition still gives the key away");
    let held = node
        .owner(moving.holder, |owner| {
            owner.registry.incarnation_of(&moving.key)
        })
        .await
        .expect("the former partition holds the branch until the new one took it over");

    let mut placing = Box::pin(node.place(&moving.key, at(2)));
    timeout(HANG_GUARD, async {
        nervix_primitives::select! {
            placed = &mut placing => panic!("the round waits for its follower: {placed:?}"),
            () = follower.heard.notified() => {}
        }
    })
    .await
    .expect("the owner tells its follower about the branch");
    let used = node
        .runtime
        .partition_using(
            &domain("default"),
            &transition,
            &moving.key,
            HeldCopy::Branch(held),
        )
        .expect("the owner's node names the branch while its follower has yet to take it");
    assert_eq!(used.unit, moving.claimant);
    let default = domain("default");
    let mut announced = pin!(
        node.runtime
            .announced_table(&default, &transition, used.unit)
    );
    assert!(
        announced.as_mut().now_or_never().is_none(),
        "the follower has yet to take the branch"
    );

    drop(placing);
    let announced = timeout(HANG_GUARD, announced)
        .await
        .expect("no round holds the owner any more")
        .expect("the owner stays on this node");
    assert!(announced.names(&used));
}

/// The former partition tells its followers that a branch left before it answers the claimant. When
/// that request ends too early the claimant asks again, and the followers hear of it again: one that
/// never did would keep the branch's state after the branch itself is gone. The branch stops
/// counting where it left either way.
#[nervix_primitives::test]
async fn a_repeated_forget_tells_the_followers_that_the_first_one_did_not_reach() {
    let (node, moving) = KeyToMove::start().await;

    let follower = node.follow_silently(moving.holder).await;
    let mut answers = Vec::new();
    for _ in 0..2 {
        let forget = node.ask(moving.forget());
        answers.push(follower.cut_short(forget).await);
    }

    assert!(!node.holds(moving.holder, &moving.key).await);
    assert_eq!(
        (answers, node.reported_branches()),
        (vec![None, None], 0),
        "the partition answers only once its follower knows that the branch left"
    );
}

/// A backup reads each partition on that partition's own node. When it reads the claimant before the
/// claimant took a branch over, and the former partition after it forgot the branch, the archive
/// holds the branch nowhere. So the former partition forgets nothing from the moment a quiesced cut
/// asks for its instant until that cut has ended.
#[nervix_primitives::test]
async fn a_branch_is_forgotten_only_after_a_cut_that_asked_before_it() {
    let (node, moving) = KeyToMove::start().await;
    let cut = node.runtime.hold_backup_cut(&domain("default"));
    let mut forget = pin!(node.ask(moving.forget()));
    assert!(
        forget.as_mut().now_or_never().is_none(),
        "the former partition waits for the cut"
    );
    assert_eq!(node.reported_branches(), 1, "the cut finds the branch");

    drop(cut);

    assert_eq!(forget.await, Ok(PartitionTransitionAnswer::Forgotten));
    assert!(!node.holds(moving.holder, &moving.key).await);
}

/// A topic that grew can still hold older records of a key in the partition the key moved away from.
/// They begin a branch of their own there. A claimant whose forget was never confirmed repeats it,
/// and that takes only the branch it claimed.
#[nervix_primitives::test]
async fn a_repeated_forget_leaves_a_branch_that_began_after_the_claim() {
    let (node, moving) = KeyToMove::start_inherited().await;
    let first = node
        .owner(moving.holder, |owner| {
            owner.registry.incarnation_of(&moving.key)
        })
        .await;
    let moved = node
        .place(&moving.key, at(2))
        .await
        .assured("the partition takes the key over");
    assert_eq!(
        Some(moved),
        first,
        "a branch keeps its incarnation as it moves"
    );
    node.take_keys_over(moving.claimant).await;
    assert!(!node.holds(moving.holder, &moving.key).await);
    let late = moving.named_by_an_older_record();
    node.place(&late, at(3))
        .await
        .assured("an older record of the key begins a branch where it arrives");

    let answer = node.ask(moving.forget()).await;
    assert_eq!(answer, Ok(PartitionTransitionAnswer::Forgotten));
    assert!(
        node.holds(moving.holder, &late).await,
        "a repeated forget takes only the branch that was claimed"
    );
}

/// An older record of a key can reach the former partition of a grown topic after the key's new
/// partition found it there, and before it asks for it. The record makes the branch the former
/// partition's own, whether its entry point has to ask for the branch or only reports the record.
/// So the claimant hears that nothing is held for it. Given away all the same, the branch would wait
/// there to be forgotten while nothing counts it as pending: the change could end first, and the
/// former partition would never place a record of the key again.
#[nervix_primitives::test]
async fn a_key_that_input_confirmed_is_not_given_to_a_claimant_that_found_it_before() {
    for branch_known in [false, true] {
        let (node, moving) = KeyToMove::start_inherited().await;
        let located = node
            .ask(PartitionTransitionRequest::Locate {
                subject: moving.claim_subject(),
                fingerprint: moving.key.fingerprint(),
            })
            .await;
        assert!(
            matches!(located, Ok(PartitionTransitionAnswer::Located(Some(_)))),
            "the former partition holds the key for whoever asks: {located:?}"
        );
        let late = moving.named_by_an_older_record();
        if branch_known {
            node.report(moving.holder, &late, at(2)).await;
        } else {
            node.place(&late, at(2))
                .await
                .assured("an older record reaches the partition that holds the key");
        }

        let released = node.ask(moving.release()).await;
        assert_eq!(
            released,
            Ok(PartitionTransitionAnswer::Claim(
                PartitionClaimOutcome::NotHeld
            )),
            "with a branch its entry point knows: {branch_known}"
        );

        assert_eq!(node.pending(&moving.epoch), 0, "nothing is left to move");
        node.apply(&scheduled(&moving.epoch).with_partition_transition_retired(&by_tenant()))
            .await;
        node.place(&late, at(3))
            .await
            .assured("the partition goes on placing the records of its key");
    }
}

/// A branch in the former partition of a grown topic can still emit on its own timer, carrying its
/// origin from before the topic grew. The downstream processor's activity report still keeps the
/// branch active, but must neither confirm the key in the former partition nor keep the transition
/// from retiring once the branch goes idle.
#[nervix_primitives::test]
async fn a_report_from_an_earlier_epoch_leaves_the_key_claimable_and_lets_the_change_end() {
    let before = first_epoch(inherited(4));
    let timer_row_key = inherited_tenant("acme", 1, &before);

    // Part 1: an earlier-epoch report refreshes activity without confirming the key, so a claimant
    // still finds and claims the branch.
    let (node, moving) = KeyToMove::start_inherited().await;
    node.report(moving.holder, &timer_row_key, at(2)).await;

    let last_activity = node
        .owner(moving.holder, |owner| {
            owner.registry.last_activity_of(&moving.key)
        })
        .await;
    assert_eq!(
        last_activity,
        Some(at(2)),
        "an earlier-epoch timer row still counts as activity"
    );
    assert_eq!(
        node.pending(&moving.epoch),
        1,
        "an earlier-epoch timer row must not confirm the key in its former partition"
    );
    let located = node
        .ask(PartitionTransitionRequest::Locate {
            subject: moving.claim_subject(),
            fingerprint: moving.key.fingerprint(),
        })
        .await;
    assert!(
        matches!(located, Ok(PartitionTransitionAnswer::Located(Some(_)))),
        "a claimant still finds the key after an earlier-epoch report: {located:?}"
    );
    let released = node.ask(moving.release()).await;
    assert!(
        matches!(
            released,
            Ok(PartitionTransitionAnswer::Claim(
                PartitionClaimOutcome::Released { .. }
            ))
        ),
        "a claimant still receives the branch after an earlier-epoch report: {released:?}"
    );

    // Part 2: if no record ever arrives after the timer output, the unconfirmed branch still
    // expires once TTL passes and lets the partition transition end.
    let (node, moving) = KeyToMove::start_inherited().await;
    node.report(moving.holder, &timer_row_key, at(2)).await;
    node.owner(moving.holder, |owner| {
        assert!(
            owner.expire(at(3)).is_none(),
            "the branch stays alive during the first TTL window after the transition began"
        );
        let expired = owner.expire(lifetimes_after(at(3), 1));
        assert!(
            expired.is_some(),
            "the branch expires once TTL passes after its last timer activity"
        );
    })
    .await;
    assert_eq!(
        node.pending(&moving.epoch),
        0,
        "no pending key remains once the timer-only branch expires"
    );
}

/// After a current-epoch record has confirmed a key in its former partition, a late timer row from
/// before the topic grew may still report activity with a later timestamp. That report must not
/// replace the stored current-epoch origin with the earlier epoch's origin.
#[nervix_primitives::test]
async fn a_report_from_an_earlier_epoch_does_not_downgrade_a_current_epoch_origin() {
    let before = first_epoch(inherited(4));
    let timer_row_key = inherited_tenant("acme", 1, &before);
    let (node, moving) = KeyToMove::start_inherited().await;
    let current = moving.named_by_an_older_record();

    node.report(moving.holder, &current, at(2)).await;
    assert_eq!(node.pending(&moving.epoch), 0);

    node.report(moving.holder, &timer_row_key, at(5)).await;
    let table_origin = node
        .service(moving.holder)
        .view
        .load()
        .branches
        .get_key_value(&moving.key)
        .and_then(|(key, _)| key.inherited_origin());
    let (stored_origin, last_activity) = node
        .owner(moving.holder, |owner| {
            let stored = owner
                .registry
                .stored_key(&moving.key)
                .and_then(BranchKey::inherited_origin);
            let activity = owner.registry.last_activity_of(&moving.key);
            (stored, activity)
        })
        .await;
    assert_eq!(
        stored_origin,
        current.inherited_origin(),
        "the registry must keep the current-epoch origin"
    );
    assert_eq!(
        table_origin,
        current.inherited_origin(),
        "the published table must keep the current-epoch origin"
    );
    assert_eq!(
        last_activity,
        Some(at(5)),
        "the late earlier-epoch report still counts as activity"
    );
}

/// A customer that moved to its new partition in the current epoch stays settled there when that
/// partition restarts, moves or fails over: the restarted partition does not publish it as held
/// outside its place, and an older record in the former partition starts its own branch instead of
/// taking the customer back.
#[nervix_primitives::test]
async fn a_restarted_new_partition_keeps_its_moved_key_when_an_older_record_arrives() {
    let (node, moving) = KeyToMove::start_inherited().await;
    let original = node.lifetime_of(moving.holder, &moving.key).await;
    let moved = node
        .place(&moving.key, at(2))
        .await
        .assured("the new partition claims the key");
    assert_eq!(moved, original);
    node.take_keys_over(moving.claimant).await;
    assert!(
        !node.holds(moving.holder, &moving.key).await,
        "the former partition forgot the moved key"
    );

    node.stop_partition(moving.claimant).await;
    node.start_partitions(&scheduled(&moving.epoch)).await;

    assert_eq!(
        node.pending(&moving.epoch),
        0,
        "a restarted partition does not count an already-moved key as pending"
    );

    let late = moving.named_by_an_older_record();
    let older = node
        .place(&late, at(3))
        .await
        .assured("an older record starts its own branch in the former partition");
    assert_ne!(
        older, original,
        "the older record must not steal the moved branch's lifetime back"
    );
    assert!(
        node.holds(moving.claimant, &moving.key).await,
        "the new partition keeps its moved key"
    );
    assert_eq!(
        node.lifetime_of(moving.claimant, &moving.key).await,
        original,
        "the new partition preserves the moved key's lifetime"
    );
}

/// A key that its own partition's input confirmed in the current epoch stays settled there across
/// a restart: the restarted owner neither lists it as pending nor gives it away to another
/// partition of the same epoch.
#[nervix_primitives::test]
async fn a_restarted_partition_keeps_a_key_that_its_own_input_confirmed() {
    let (node, moving) = KeyToMove::start_inherited().await;
    let original = node.lifetime_of(moving.holder, &moving.key).await;
    let late = moving.named_by_an_older_record();
    let confirmed = node
        .place(&late, at(2))
        .await
        .assured("an older record confirms the key in its former partition");
    assert_eq!(confirmed, original);
    // Persist the updated current-epoch origin before stopping the partition.
    let saved = node
        .owner(moving.holder, |owner| owner.registry_checkpoint())
        .await
        .assured("the confirmed registry encodes");
    node.runtime
        .persist_branch_lru_snapshot(node.registry_of(moving.holder), saved)
        .assured("the node persists the confirmed registry");

    node.stop_partition(moving.holder).await;
    node.start_partitions(&scheduled(&moving.epoch)).await;

    assert_eq!(
        node.pending(&moving.epoch),
        0,
        "a restarted partition does not count a confirmed key as pending"
    );
    let located = node
        .ask(PartitionTransitionRequest::Locate {
            subject: moving.claim_subject(),
            fingerprint: moving.key.fingerprint(),
        })
        .await;
    assert_eq!(
        located,
        Ok(PartitionTransitionAnswer::Located(None)),
        "a confirmed key is not published for other partitions after restart"
    );
    let released = node.ask(moving.release()).await;
    assert_eq!(
        released,
        Ok(PartitionTransitionAnswer::Claim(
            PartitionClaimOutcome::NotHeld
        )),
        "a restarted partition does not give away a confirmed key"
    );
}

/// A former partition that gave a key away and restarted before the claimant had it forgotten keeps
/// the key draining and given to that claimant: an older record cannot confirm the same lifetime in
/// the former partition, and a restarted claimant still finds the key in the former partition's
/// catalog and has it forgotten.
#[nervix_primitives::test]
async fn a_restarted_former_partition_keeps_a_given_key_draining_until_forgotten() {
    let (node, moving) = KeyToMove::start_inherited().await;
    let original = node.lifetime_of(moving.holder, &moving.key).await;

    // Hold the claimant's follower so the claimant stores the key before telling the former
    // partition to forget it.
    let follower = node.follow_silently(moving.claimant).await;
    let placed = follower.cut_short(node.place(&moving.key, at(2))).await;
    assert!(
        placed.is_none(),
        "the claim waits for its follower: {placed:?}"
    );
    assert!(
        node.holds(moving.claimant, &moving.key).await,
        "the claimant stored the key it took over"
    );
    assert!(
        node.holds(moving.holder, &moving.key).await,
        "the former partition still holds the released copy"
    );

    // Both partitions restart before the forget completes.
    node.stop_partition(moving.holder).await;
    node.stop_partition(moving.claimant).await;
    node.start_partitions(&scheduled(&moving.epoch)).await;

    node.owner(moving.holder, |owner| {
        assert!(
            owner.table.is_released(&moving.key),
            "the restarted former partition keeps the given key released"
        );
        assert_eq!(
            owner.given_to(&moving.key),
            Some(moving.claimant),
            "the restarted former partition remembers which claimant took the key"
        );
    })
    .await;

    // An older record arriving at the former partition drops the draining copy once the claimant
    // confirms it has the key, and starts a distinct lifetime rather than reusing the moved one.
    follower.answer_again();
    let late = moving.named_by_an_older_record();
    let older = timeout(HANG_GUARD, node.place(&late, at(3)))
        .await
        .assured("the older record completes once the claimant settles")
        .assured("the former partition places the older record");
    assert_ne!(
        older, original,
        "the former partition must not reuse the lifetime it already gave to the claimant"
    );
    assert_eq!(
        node.lifetime_of(moving.claimant, &moving.key).await,
        original,
        "the claimant keeps the original lifetime"
    );
}

/// A claim cut off by a restart of the new partition after it stored the key still ends with the
/// former partition forgetting its copy, even when no further record of the key arrives.
#[nervix_primitives::test]
async fn a_restarted_new_partition_still_has_the_former_partition_forget_the_key() {
    let (node, moving) = KeyToMove::start_inherited().await;
    let follower = node.follow_silently(moving.claimant).await;
    let placed = follower.cut_short(node.place(&moving.key, at(2))).await;
    assert!(
        placed.is_none(),
        "the claim waits for its follower: {placed:?}"
    );
    assert!(
        node.holds(moving.claimant, &moving.key).await,
        "the claimant stored the key it took over"
    );
    assert!(
        node.holds(moving.holder, &moving.key).await,
        "the former partition still holds its copy"
    );

    node.stop_partition(moving.claimant).await;
    node.start_partitions(&scheduled(&moving.epoch)).await;
    follower.answer_again();

    // The claimant's catalog read still finds the key given to it on the former partition and
    // forgets it, while the claimant itself reports no key pending.
    node.take_keys_over(moving.claimant).await;
    assert!(
        !node.holds(moving.holder, &moving.key).await,
        "the former partition forgets the key it gave away"
    );
    assert_eq!(node.pending(&moving.epoch), 0, "no key remains pending");
}

/// An older record keeps a key in the former partition of a grown topic, and the key's new partition
/// then begins it anew for a newer one. Both branches run at the same time, and what one of them
/// left behind can lie beside the other's. So the branch that began later has the higher lifetime,
/// whatever each partition placed before.
#[nervix_primitives::test]
async fn a_key_begun_anew_has_a_later_lifetime_than_the_branch_its_former_partition_kept() {
    let before = first_epoch(inherited(4));
    let epoch = changed_epoch(inherited(4), inherited(8));
    let node = TestNode::start().await;
    node.apply(&scheduled(&before)).await;
    for (name, second) in [("umbrella", 1), ("globex", 2), ("acme", 3)] {
        node.place(&inherited_tenant(name, 1, &before), at(second))
            .await
            .assured("the partition places a key of its own");
    }
    node.apply(&scheduled(&epoch)).await;
    node.activate().await;

    let kept = node
        .place(&inherited_tenant("acme", 1, &epoch), at(4))
        .await
        .assured("an older record keeps the branch where it is");
    let begun_anew = node
        .place(&inherited_tenant("acme", 5, &epoch), at(5))
        .await
        .assured("a newer record begins a branch in the partition it arrived in");
    assert!(
        begun_anew > kept,
        "the later branch has lifetime {begun_anew} and the kept one {kept}"
    );
    let new_here = node
        .place(&inherited_tenant("initech", 5, &epoch), at(6))
        .await
        .assured("the partition goes on placing keys");
    assert!(new_here > begun_anew, "a partition's lifetimes only rise");
}

/// A released branch waits until its claimant stored what it took over, however long that takes.
/// Neither another release nor an expiry scan ends its lifetime. Only the claimant's forget does.
#[nervix_primitives::test]
async fn a_released_key_survives_expiry_until_the_claimant_forgets_it() {
    let (node, moving) = KeyToMove::start_inherited().await;
    let service = node.service(moving.holder);
    node.owner(moving.holder, |owner| {
        let held = owner.registry.incarnation_of(&moving.key);
        let start = owner
            .transition
            .as_ref()
            .expect("the partition is in the transition")
            .start();
        let (released, release) = owner.release(&moving.key, moving.claimant);
        let PartitionClaimOutcome::Released {
            key: ReleasedKey::Branch(_),
            start: released_in,
        } = &released
        else {
            panic!("the partition gives the branch it holds away, not {released:?}");
        };
        assert_eq!(
            *released_in, start,
            "a release names the start that made it"
        );
        let release = release.expect("the first release is published");
        assert_eq!(release.changes[0].kind, BranchDecisionKind::Release);
        // The last scan passes over nothing but a released key: no other left since the one before,
        // and the change is long under way.
        for lifetimes in 1..=3 {
            assert!(
                owner.expire(lifetimes_after(at(1), lifetimes)).is_none(),
                "a claim cannot lose the held key"
            );
        }
        assert_eq!(owner.registry.incarnation_of(&moving.key), held);
        assert_eq!(
            owner.release(&moving.key, moving.claimant),
            (released, None),
            "a repeated release gives the same branch"
        );

        let removed = owner
            .forget(&moving.key)
            .expect("a forget publishes the removal");
        assert_eq!(removed.changes[0].kind, BranchDecisionKind::Remove);
        assert!(
            owner.forget(&moving.key).is_none(),
            "a repeated forget changes nothing"
        );
        assert!(service.view.load().entry(&moving.key).is_some());
        let former = FormerViews::default();
        assert!(
            service.publish(&release, &former),
            "the release applies to the installed table"
        );
        assert!(
            service.publish(&removed, &former),
            "the removal applies after the release"
        );
        assert!(service.view.load().entry(&moving.key).is_none());
    })
    .await;
}

/// Once the count changed, the records of a key go to its new partition. The former one hears of
/// none, however many arrive, and cannot tell that a branch is idle. So a branch that waits to be
/// taken over outlives its TTL there, and leaves its new partition if it is idle.
#[nervix_primitives::test]
async fn a_branch_that_waits_to_be_taken_over_outlives_its_ttl() {
    let (node, moving) = KeyToMove::start().await;
    node.owner(moving.holder, |owner| {
        for lifetimes in 1..=3 {
            assert!(
                owner.expire(lifetimes_after(at(1), lifetimes)).is_none(),
                "a record of the key may wait in its new partition"
            );
        }
    })
    .await;

    node.take_keys_over(moving.claimant).await;
    assert!(!node.holds(moving.holder, &moving.key).await);
    node.owner(moving.claimant, |owner| {
        let removal = owner
            .expire(lifetimes_after(at(1), 3))
            .expect("an idle branch leaves its new partition");
        assert_eq!(removal.changes.len(), 1);
        assert!(!owner.registry.contains_key(&moving.key));
    })
    .await;
}

/// The records of a grown topic's keys are placed one after another, and each may first take its
/// branch over from the former partition. A key further back waits for that, and its former
/// partition hears nothing of it. So while keys are still leaving a partition, none of the others it
/// holds expires there.
#[nervix_primitives::test]
async fn an_idle_inherited_branch_stays_while_its_partition_still_gives_others_away() {
    let before = first_epoch(inherited(4));
    let epoch = changed_epoch(inherited(4), inherited(8));
    let holder = Unit::partition(1);
    let node = TestNode::start().await;
    node.apply(&scheduled(&before)).await;
    for name in ["acme", "beta"] {
        node.place(&inherited_tenant(name, 1, &before), at(1))
            .await
            .assured("the partition places a key of its own");
    }
    node.apply(&scheduled(&epoch)).await;
    let first_scan = lifetimes_after(at(1), 1);
    node.owner(holder, |owner| {
        assert!(
            owner.expire(first_scan).is_none(),
            "the change only just reached the partition"
        );
    })
    .await;
    node.place(&inherited_tenant("acme", 5, &epoch), at(2))
        .await
        .assured("the partition takes the key over");
    node.take_keys_over(Unit::partition(5)).await;

    let beta = inherited_tenant("beta", 1, &before);
    let passed = lifetimes_after(first_scan, 1);
    node.owner(holder, |owner| {
        assert!(
            owner.expire(passed).is_none(),
            "a record of the other key may wait behind the one that was just placed"
        );
        let removal = owner
            .expire(passed)
            .expect("no key left the partition since its last scan");
        assert_eq!(removal.changes.len(), 1);
        assert!(!owner.registry.contains_key(&beta));
    })
    .await;
    assert_eq!(
        node.pending(&epoch),
        0,
        "an expired key no longer keeps the change open"
    );
}

/// Only the partition that took a branch over knows that the former one still has to forget it. So
/// it keeps the branch past its TTL until that is done. Otherwise the former partition would hold
/// the key for good, and the change would never end.
#[nervix_primitives::test]
async fn a_branch_taken_over_outlives_its_ttl_until_its_former_partition_forgot_it() {
    let (node, moving) = KeyToMove::start_inherited().await;
    let follower = node.follow_silently(moving.claimant).await;
    let placed = follower.cut_short(node.place(&moving.key, at(2))).await;
    assert!(
        placed.is_none(),
        "the partition answers before its follower knows the branch: {placed:?}"
    );
    assert_eq!(
        node.pending(&moving.epoch),
        1,
        "the former partition has yet to forget the branch"
    );

    let passed = at(2).checked_add(TTL).assured("the test instants fit");
    node.owner(moving.claimant, |owner| {
        assert!(
            owner.expire(passed).is_none(),
            "the branch reminds its partition of the forget it owes"
        );
    })
    .await;
    follower.answer_again();
    node.take_keys_over(moving.claimant).await;
    assert_eq!(
        node.pending(&moving.epoch),
        0,
        "no partition holds a key to move"
    );
    node.owner(moving.claimant, |owner| {
        assert!(
            owner.expire(passed).is_some(),
            "an idle branch leaves once nothing depends on it"
        );
    })
    .await;
}

/// A claimant can answer its record while the former partition's follower has not accepted the
/// deletion. The change stays open until that follower confirms it and the separate forget worker
/// finishes. The claimant may then let the branch leave at its ordinary idle lifetime.
#[nervix_primitives::test]
async fn a_branch_whose_forget_waits_for_a_follower_expires_after_confirmation() {
    let (node, moving) = KeyToMove::start().await;
    node.ask(moving.release())
        .await
        .assured("the former partition gives the branch to its new one");
    let follower = node.follow_silently(moving.holder).await;
    let placed = follower.cut_short(node.place(&moving.key, at(2))).await;
    assert!(
        matches!(placed, Some(Ok(_))),
        "the claimant can take the branch before the former follower saves its removal: {placed:?}"
    );
    assert_eq!(
        node.pending(&moving.epoch),
        1,
        "the holder publishes the key until its follower confirms the deletion"
    );

    let passed = lifetimes_after(at(2), 1);
    node.owner(moving.claimant, |owner| {
        assert!(
            owner.expire(passed).is_none(),
            "the branch reminds its partition of the forget it owes"
        );
    })
    .await;
    follower.answer_again();
    node.take_keys_over(moving.claimant).await;
    assert!(!node.holds(moving.holder, &moving.key).await);
    assert_eq!(
        node.pending(&moving.epoch),
        0,
        "the confirmed forget no longer holds the transition open"
    );
    node.apply(&scheduled(&moving.epoch).with_partition_transition_retired(&by_tenant()))
        .await;
    node.owner(moving.claimant, |owner| {
        let removal = owner
            .expire(passed)
            .expect("an idle branch leaves once its transition retired");
        assert_eq!(removal.changes.len(), 1);
        assert!(!owner.registry.contains_key(&moving.key));
    })
    .await;
}

/// A full partition makes room with its least recent branch. One that it took over stays until its
/// former partition has forgotten it. Only the branch's entry remembers to ask for that, so without
/// it the change would never end. A new key has its place at once all the same, and so has one that
/// the partition takes over. The partition holds more than its share until then.
#[nervix_primitives::test]
async fn a_full_partition_keeps_a_branch_until_its_former_partition_forgot_it() {
    let before = first_epoch(inherited(4));
    let epoch = changed_epoch(inherited(4), inherited(8));
    let claimant = Unit::partition(5);
    let taken_over = inherited_tenant("acme", 5, &epoch);
    let arriving = inherited_tenant("beta", 5, &epoch);
    for arriving_moves in [false, true] {
        let node = TestNode::start().await;
        node.apply(&scheduled(&before)).await;
        node.place(&inherited_tenant("acme", 1, &before), at(1))
            .await
            .assured("the partition places a key of its own");
        if arriving_moves {
            node.place(&inherited_tenant("beta", 1, &before), at(1))
                .await
                .assured("the partition places a key of its own");
        }
        node.apply(&scheduled(&epoch)).await;
        let follower = node.follow_silently(claimant).await;
        node.owner(claimant, |owner| owner.limit = Some(NonZeroUsize::MIN))
            .await;
        let placed = follower.cut_short(node.place(&taken_over, at(2))).await;
        assert!(
            placed.is_none(),
            "the partition answers before its follower knows the branch: {placed:?}"
        );

        follower.answer_again();
        node.place(&arriving, at(3))
            .await
            .assured("the partition has a place for the key at once");

        node.take_keys_over(claimant).await;
        assert_eq!(
            node.pending(&epoch),
            0,
            "the former partition forgot the branch, so the change can end"
        );
        node.owner(claimant, |owner| {
            let removal = owner
                .trim_to_limit(None)
                .expect("the branch leaves once nothing depends on it");
            assert_eq!(removal.changes.len(), 1);
            assert_eq!(
                owner.registry.len(),
                1,
                "one branch is all the limit admits"
            );
            assert!(owner.registry.contains_key(&arriving));
        })
        .await;
    }
}

/// A branch that stays beyond the partition's share is one of the others again as soon as a record of
/// it arrives: the most recent one. So the least recent of the others makes room for it.
#[nervix_primitives::test]
async fn a_record_brings_a_branch_back_that_only_waited_to_be_forgotten() {
    let (node, moving) = KeyToMove::start().await;
    let follower = node.follow_silently(moving.claimant).await;
    let placed = follower.cut_short(node.place(&moving.key, at(2))).await;
    assert!(
        placed.is_none(),
        "the partition answers before its follower knows the branch: {placed:?}"
    );

    let (recent, next) = (tenant("recent"), tenant("next"));
    node.owner(moving.claimant, |owner| {
        owner.limit = Some(NonZeroUsize::MIN);
        owner.place(ordered(&recent), at(3));
        assert_eq!(
            owner.registry.len(),
            2,
            "the former partition has yet to forget the branch"
        );

        let removal = owner
            .place(ordered(&moving.key), at(4))
            .publication
            .expect("the other branch makes room");
        assert_eq!(removal.changes.len(), 1);
        assert!(!owner.registry.contains_key(&recent));
        assert!(owner.registry.contains_key(&moving.key));

        owner.place(ordered(&next), at(5));
        assert!(
            owner.registry.contains_key(&moving.key),
            "the former partition still has to forget the branch"
        );
        assert!(owner.registry.contains_key(&next));
    })
    .await;
}

/// A record can have a branch taken over and get no answer, as when a follower fails right then. It
/// asks again after a moment, and another key can need the room meanwhile. The record still finds
/// the branch, rather than its key begun afresh.
#[nervix_primitives::test]
async fn a_record_that_asks_again_finds_the_branch_it_had_taken_over() {
    let (from, to) = (direct(4), direct(6));
    let (claimant, holder) = (Unit::partition(0), Unit::partition(2));
    let moving = moved_tenant(from, holder, to, claimant);
    let staying = moved_tenant(from, claimant, to, claimant);
    let node = TestNode::start().await;
    node.apply(&scheduled(&first_epoch(from))).await;
    let held = node
        .place(&moving, at(1))
        .await
        .assured("the partition places a key of its own");
    node.apply(&scheduled(&changed_epoch(from, to))).await;
    let follower = node.follow_silently(claimant).await;
    node.owner(claimant, |owner| owner.limit = Some(NonZeroUsize::MIN))
        .await;
    let placed = follower.cut_short(node.place(&moving, at(2))).await;
    assert!(
        placed.is_none(),
        "the partition answers before its follower knows the branch: {placed:?}"
    );

    follower.answer_again();
    node.place(&staying, at(3))
        .await
        .assured("the partition has a place for the other key at once");
    assert!(
        node.holds(claimant, &moving).await,
        "the branch stays while its former partition has yet to forget it"
    );
    let placed = node
        .place(&moving, at(2))
        .await
        .assured("the record has its place");
    assert_eq!(placed, held, "the record continues the branch of its key");
}

/// A branch that was taken over stays until its former partition has forgotten it, which waits for
/// every follower. A partition whose follower is behind therefore takes over no further branch, or
/// each of them would stay beyond its share.
#[nervix_primitives::test]
async fn a_partition_takes_no_further_branch_over_while_a_follower_is_behind() {
    let (from, to) = (direct(4), direct(6));
    let (claimant, holder) = (Unit::partition(0), Unit::partition(2));
    let mut moving = moved_tenants(from, holder, to, claimant);
    let first = moving.next().expect("some tenant moves");
    let second = moving.next().expect("another tenant moves");
    let node = TestNode::start().await;
    node.apply(&scheduled(&first_epoch(from))).await;
    node.place(&first, at(1))
        .await
        .assured("the partition places a key of its own");
    let held = node
        .place(&second, at(1))
        .await
        .assured("the partition places a key of its own");
    node.apply(&scheduled(&changed_epoch(from, to))).await;
    let follower = node.follow_silently(claimant).await;
    for key in [&first, &second] {
        let placed = follower.cut_short(node.place(key, at(2))).await;
        assert!(
            placed.is_none(),
            "the partition answers before its follower knows the branch: {placed:?}"
        );
    }
    assert!(node.holds(claimant, &first).await);
    assert!(
        !node.holds(claimant, &second).await,
        "the follower has yet to hear of the first branch"
    );

    follower.answer_again();
    let placed = node
        .place(&second, at(2))
        .await
        .assured("the partition takes the second branch over");
    assert_eq!(placed, held, "the record continues the branch of its key");
}

/// A smaller share makes a partition remove its least recent branches. One that its former
/// partition has yet to forget stays until that is done, and leaves then.
#[nervix_primitives::test]
async fn a_smaller_share_removes_a_branch_once_its_former_partition_forgot_it() {
    let (node, moving) = KeyToMove::start().await;
    let follower = node.follow_silently(moving.claimant).await;
    let placed = follower.cut_short(node.place(&moving.key, at(2))).await;
    assert!(
        placed.is_none(),
        "the partition answers before its follower knows the branch: {placed:?}"
    );

    let (settled, recent) = (tenant("settled"), tenant("recent"));
    node.owner(moving.claimant, |owner| {
        owner.place(ordered(&settled), at(3));
        owner.place(ordered(&recent), at(4));
        owner.limit = Some(NonZeroUsize::MIN);
        let removal = owner
            .trim_to_limit(None)
            .expect("a smaller share removes a branch");
        assert_eq!(removal.changes.len(), 1);
        assert!(!owner.registry.contains_key(&settled));
        assert!(
            owner.registry.contains_key(&moving.key),
            "the branch reminds its partition of the forget it owes"
        );
    })
    .await;

    follower.answer_again();
    node.take_keys_over(moving.claimant).await;
    node.owner(moving.claimant, |owner| {
        owner
            .trim_to_limit(None)
            .expect("the branch leaves once nothing depends on it");
        assert_eq!(owner.registry.len(), 1);
        assert!(owner.registry.contains_key(&recent));
    })
    .await;
    assert_eq!(
        node.pending(&moving.epoch),
        0,
        "no partition holds a key to move"
    );
}

/// Two entry points can have a record of one moving key at the same time. The first request takes the
/// branch over, and the second waits for its turn. A new key that needs the room by then waits behind
/// it, so both records continue the branch before it has to leave.
#[nervix_primitives::test]
async fn a_new_key_evicts_no_branch_that_an_earlier_request_waits_for() {
    let (from, to) = (direct(4), direct(6));
    let (claimant, holder) = (Unit::partition(0), Unit::partition(2));
    let moving = moved_tenant(from, holder, to, claimant);
    let staying = moved_tenant(from, claimant, to, claimant);
    let epoch = changed_epoch(from, to);
    let node = TestNode::start().await;
    node.apply(&scheduled(&first_epoch(from))).await;
    let held = node
        .place(&moving, at(1))
        .await
        .assured("the partition places a key of its own");
    node.apply(&scheduled(&epoch)).await;
    node.owner(claimant, |owner| owner.limit = Some(NonZeroUsize::MIN))
        .await;

    let (asking, asked) = (node.service(claimant), node.service(holder));
    let asked_is_busy = asked.owner.lock().await;
    let new_key = async {
        // The former partition releases the key, then is busy again before it can forget it.
        let_others_wait().await;
        let mut busy_again = Box::pin(asked.owner.lock());
        assert!(futures_util::poll!(busy_again.as_mut()).is_pending());
        drop(asked_is_busy);
        let asked_is_busy = busy_again.await;
        let_others_wait().await;
        // The new key asks when the first request has all but noted that the branch was forgotten,
        // which makes it evictable.
        let asking_is_busy = asking.owner.lock().await;
        drop(asked_is_busy);
        let_others_wait().await;
        let mut placing = Box::pin(node.place(&staying, at(3)));
        assert!(futures_util::poll!(placing.as_mut()).is_pending());
        drop(asking_is_busy);
        placing.await
    };
    let (first, second, new) = timeout(HANG_GUARD, async {
        tokio::join!(
            node.place(&moving, at(2)),
            node.place(&moving, at(2)),
            new_key
        )
    })
    .await
    .expect("every request has its turn");

    let first = first.assured("the partition takes its key over");
    assert_eq!(first, held, "the first record continues the branch");
    let second = second.assured("the partition holds the key by then");
    assert_eq!(second, held, "the second record continues the branch too");
    new.assured("the partition has a place for the new key");
    assert_eq!(node.pending(&epoch), 0, "no partition holds a key to move");
    node.owner(claimant, |owner| {
        assert_eq!(
            owner.registry.len(),
            1,
            "one branch is all the limit admits"
        );
        assert!(owner.registry.contains_key(&staying));
    })
    .await;
}

/// A partition tells its followers about a branch it took over only once it has stored it. Where
/// that fails, no follower knows the branch yet, so the former partition keeps it there too.
#[nervix_primitives::test]
async fn a_taken_over_branch_that_was_not_stored_stays_with_its_former_partition() {
    let (node, moving) = KeyToMove::start().await;

    let assignment = node
        .runtime
        .state_assignment_for_unit(&DomainNodeUnitRef::new(
            parametrizer_node().in_domain(&domain("default")),
            moving.claimant,
        ));
    let stored_as = assignment.load_full();
    assignment.store(None);
    let refusal = node
        .place(&moving.key, at(2))
        .await
        .expect_err("a registry without its stored identity is not stored");
    assert!(
        matches!(
            refusal.current_context(),
            BranchOwnershipError::Refused(RemoteOperationFailure::Failed { .. })
        ),
        "{refusal:#}"
    );
    assignment.store(stored_as);

    moving.stays_while_a_follower_may_not_know_it(&node).await;
    moving.moves_once_every_follower_knows_it(&node).await;
}

/// Another node can own a partition already while the service here still decides for the nodes that
/// have yet to learn of it. No stored registry names a branch this service takes over then. So the
/// former partition keeps the branch, however many followers know where it went, and gives it to
/// the later owner.
#[nervix_primitives::test]
async fn a_branch_a_replaced_owner_took_over_stays_with_its_former_partition() {
    let (node, moving) = KeyToMove::start().await;
    node.keep_later_owners_registry(moving.claimant);

    let refusal = node
        .place(&moving.key, at(2))
        .await
        .expect_err("a replaced owner settles no claim");
    assert!(
        matches!(
            refusal.current_context(),
            BranchOwnershipError::Refused(RemoteOperationFailure::NotReady { .. })
        ),
        "{refusal:#}"
    );
    node.take_keys_over(moving.claimant).await;

    let given = node.ask(moving.release()).await;
    assert!(
        matches!(
            given,
            Ok(PartitionTransitionAnswer::Claim(
                PartitionClaimOutcome::Released { .. }
            ))
        ),
        "the former partition has the branch for the later owner, found {given:?}"
    );
}

/// A claim can still wait for its answer when the change retires, and the partition it asked can end
/// before it answers. Nothing was left to take over by then, so the key begins where it is asked
/// for.
#[nervix_primitives::test]
async fn a_claim_that_outlives_its_transition_places_its_key() {
    let (from, to) = (direct(8), direct(4));
    let (holder, claimant) = (Unit::partition(5), Unit::partition(1));
    let key = moved_tenant(from, holder, to, claimant);
    let moving = scheduled(&changed_epoch(from, to));
    let node = TestNode::start().await;
    node.apply(&moving).await;

    let asked = node.service(holder);
    let mut busy = asked.owner.lock().await;
    let retire = async {
        let_others_wait().await;
        node.apply(&moving.with_partition_transition_retired(&by_tenant()))
            .await;
        *busy = None;
        drop(busy);
    };
    let (placed, ()) = timeout(HANG_GUARD, async {
        tokio::join!(node.place(&key, at(1)), retire)
    })
    .await
    .expect("a retirement never waits for a claim");

    placed.assured("a claim with nothing left to take over holds back no record");
}

/// A planned move copies an owner while another partition may still owe it the answer to a claim.
/// The copy waits for that claim, so the branch it takes over moves with the others.
#[nervix_primitives::test]
async fn a_copy_of_an_owner_includes_the_branch_it_is_claiming() {
    let (node, moving) = KeyToMove::start().await;

    let asked = node.service(moving.holder);
    let busy = asked.owner.lock().await;
    let copy = async {
        let_others_wait().await;
        node.runtime
            .checkpoint_parametrizer_partition(
                &parametrizer_node().in_domain(&domain("default")),
                moving.claimant,
            )
            .await
    };
    let answer = async {
        let_others_wait().await;
        let_others_wait().await;
        drop(busy);
    };
    let (placed, copied, ()) = timeout(HANG_GUARD, async {
        tokio::join!(node.place(&moving.key, at(2)), copy, answer)
    })
    .await
    .expect("the claim ends once the partition it asked answers");

    placed.assured("the partition takes its key over");
    let copied = copied.assured("this node owns the claiming partition");
    let entries = decode_branch_lru_snapshot(&copied.payload)
        .assured("the copy holds the owner's own encoding");
    assert_eq!(
        entries
            .into_iter()
            .map(|entry| entry.key)
            .collect::<Vec<_>>(),
        vec![Some(moving.key)]
    );
}

/// A partition at its limit evicts a branch to admit one it claims. When the evicted branch was
/// itself held for another partition, nothing is left to move, so it no longer keeps the change
/// open.
#[nervix_primitives::test]
async fn a_claim_that_evicts_a_branch_held_for_another_partition_withdraws_it() {
    let (from, to) = (direct(4), direct(6));
    let (first, second) = (Unit::partition(0), Unit::partition(2));
    let into_first = moved_tenant(from, second, to, first);
    let into_second = moved_tenant(from, first, to, second);
    let epoch = changed_epoch(from, to);
    let node = TestNode::start().await;
    node.apply(&scheduled(&first_epoch(from))).await;
    for key in [&into_first, &into_second] {
        node.place(key, at(1))
            .await
            .assured("the partition places a key of its own");
    }
    node.apply(&scheduled(&epoch)).await;
    assert_eq!(node.pending(&epoch), 2, "the change moves both keys");
    node.owner(first, |owner| owner.limit = Some(NonZeroUsize::MIN))
        .await;

    node.place(&into_first, at(2))
        .await
        .assured("the first partition takes its key over");
    node.take_keys_over(first).await;

    node.owner(first, |owner| {
        assert!(owner.registry.contains_key(&into_first));
        assert!(
            !owner.registry.contains_key(&into_second),
            "one branch is all the limit admits"
        );
    })
    .await;
    assert_eq!(node.pending(&epoch), 0, "no partition holds a key to move");
}

/// A shrinking count keeps its last partitions scheduled only while they may hold keys. Once the
/// change retired they leave the installed partitions, whether this node owned them or followed
/// them, and answer the requests of nodes still in the change until the revision activates.
#[nervix_primitives::test]
async fn a_retired_shrink_sets_its_dropped_partitions_aside_until_activation() {
    for (from, to) in [(direct(8), direct(4)), (inherited(8), inherited(4))] {
        let epoch = changed_epoch(from, to);
        let mut moving = scheduled(&epoch);
        moving = with_partition_on(moving, Unit::partition(7), elsewhere());
        let node = TestNode::start().await;
        node.apply(&moving).await;
        assert_eq!(
            node.installed_partitions(),
            from.units().into_iter().collect::<BTreeSet<_>>(),
            "the partitions of the previous count stay installed while they may hold keys"
        );

        node.apply(&moving.with_partition_transition_retired(&by_tenant()))
            .await;

        let kept = to.units().into_iter().collect::<BTreeSet<_>>();
        assert_eq!(node.installed_partitions(), kept);
        assert_eq!(node.partitions_in_transition().await, BTreeSet::new());
        assert_eq!(
            node.partitions_set_aside(),
            epoch.holding_units().into_iter().collect::<BTreeSet<_>>(),
            "a node still in the change can ask the dropped partitions"
        );
        let subject = PartitionClaimSubject {
            domain: domain("default"),
            entity: parametrizer_node(),
            epoch: epoch.number,
            holder: Unit::partition(5),
            claimant: Unit::partition(1),
        };
        let demanded = if to.is_inherited() {
            inherited_tenant("acme", 1, &epoch)
        } else {
            moved_tenant(from, Unit::partition(5), to, Unit::partition(1))
        };
        let released = node
            .ask(PartitionTransitionRequest::Release {
                subject,
                key: BranchKey::to_remote_key(&Some(demanded)),
                time: PartitionReleaseTime::WorkFinished,
            })
            .await;
        assert_eq!(
            released,
            Ok(PartitionTransitionAnswer::Claim(
                PartitionClaimOutcome::NotHeld
            ))
        );

        node.activate().await;
        assert_eq!(node.partitions_set_aside(), BTreeSet::new());
        assert_eq!(node.installed_partitions(), kept);
    }
}

/// [`scheduled`], where the parametrizer also keeps the units `kept`.
fn scheduled_with_kept(epoch: &ParametrizerPartitionEpoch, kept: &[Unit]) -> ScheduledDomain {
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
    let fingerprint = SchemaFingerprint::from_digest([1; 32]);
    let parametrization = || {
        Some(ResolvedParametrization::parametrized(
            by_tenant(),
            key.clone(),
            epoch.partitions,
        ))
    };
    let declared = match epoch.partitions {
        ResolvedParametrizerPartitions::Direct(count) => ParametrizerPartitions::Direct(count),
        ResolvedParametrizerPartitions::Inherited(_) => ParametrizerPartitions::Inherited,
    };
    let mut units = epoch.partitions.units();
    units.extend(epoch.holding_units());
    units.extend(kept.iter().copied());
    let parametrizer = NodeSchedule::new(
        Model::Parametrizer(CreateParametrizer {
            labels: Default::default(),
            name: by_tenant(),
            schema: key.name.clone(),
            ttl: format!("{}s", TTL.as_secs()),
            partitions: declared,
            max_branches: nonzero!(1024u64),
        }),
        fingerprint,
    )
    .with_resolved_parametrization(parametrization())
    .with_units(&units)
    .placed_on(Some(local()), vec![local()]);
    let events = NodeSchedule::new(
        Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named("tenant_events"),
            schema: named("event"),
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::parametrized_by(by_tenant()),
            materialized_state: None,
        }),
        fingerprint,
    )
    .with_resolved_parametrization(parametrization())
    .placed_on(Some(local()), vec![local()]);
    let mut nodes = test_event_relays(&["orders", "copies"]);
    nodes.push(NodeSchedule::new(Model::Schema(key.clone()), fingerprint));
    nodes.push(parametrizer);
    nodes.push(events);
    nodes.push(test_junction("copy_orders", "orders", "copies"));
    ScheduledDomain::new(domain("default"), nodes, Vec::new())
        .with_partition_epochs(BTreeMap::from([(by_tenant(), epoch.clone())]))
}

/// A topic that began with `counts[0]` partitions grows twice before the keys of the first change
/// have all moved. The scheduler decides which units the plan of the second growth keeps, and this
/// node installs that plan and goes on with keys from the original and new partitions.
async fn assert_node_installs_second_growth(
    counts: [u16; 3],
) -> (TestNode, ParametrizerPartitionEpoch, Vec<Unit>) {
    let [first, second, third] = counts.map(inherited);
    let initial = first_epoch(first);
    let grown = changed_epoch(first, second);
    let node = TestNode::start().await;
    node.apply(&scheduled(&initial)).await;

    let quiet = inherited_tenant("quiet", 0, &initial);
    let quiet_incarnation = node
        .place(&quiet, at(1))
        .await
        .assured("the initial partition places a quiet branch");

    let in_force = scheduled(&grown);
    node.apply(&in_force).await;
    node.activate().await;

    let decided = crate::registry::partition_epochs::PartitionEpochs::decide(
        Some(&in_force),
        &BTreeMap::from([(by_tenant(), third)]),
        &nervix_models::PartitionTopology::default(),
        &BTreeSet::new(),
        &BTreeSet::from([by_tenant()]),
    );
    let kept = decided.holding_units(&by_tenant());
    let grown_again = ParametrizerPartitionEpoch::changed(Some(&grown), second, third);
    let plan = scheduled_with_kept(&grown_again, &kept);
    node.runtime
        .apply_cluster_schedule(&local(), &ClusterSchedule::from_iter([plan.clone()]))
        .await
        .assured("the node installs the plan of the second growth");
    node.activate().await;

    // A new branch lands on the newly added partition right after the second growth.
    let gamma = inherited_tenant("gamma", 6, &grown_again);
    node.place(&gamma, at(2))
        .await
        .assured("a new partition places branches immediately after the second growth");

    // The idle key from the initial layout is still listed across the transition's units and keeps
    // its original lifetime when claimed into a partition of the third layout.
    let unit_transition = node
        .owner(Unit::partition(6), |owner| {
            owner
                .transition
                .as_ref()
                .assured("the new partition is in the second growth's transition")
                .unit
                .clone()
        })
        .await;
    for unit in &kept {
        assert!(
            unit_transition.units().contains(unit),
            "every lingering holding unit belongs to transition.units()"
        );
        assert!(
            unit_transition.catalog_peers().contains(unit),
            "every lingering holding unit belongs to transition.catalog_peers()"
        );
    }
    assert_eq!(
        node.runtime.branch_partition_views_hold_key(
            &domain("default"),
            &by_tenant(),
            &unit_transition,
            &quiet,
        ),
        Some(true),
        "branch listing sees the quiet key kept in its original partition"
    );

    let quiet_moved = inherited_tenant("quiet", 6, &grown_again);
    let moved_incarnation = node
        .place(&quiet_moved, at(3))
        .await
        .assured("a new partition claims the quiet key from its lingering holding unit");
    assert_eq!(
        moved_incarnation, quiet_incarnation,
        "claiming the quiet key preserves its branch lifetime"
    );
    node.take_keys_over(Unit::partition(6)).await;
    assert_eq!(
        node.pending(&grown_again),
        0,
        "no unit still holds a pending key once quiet has moved"
    );

    // Retiring the transition drops every lingering holding unit.
    node.apply(&plan.with_partition_transition_retired(&by_tenant()))
        .await;
    node.activate().await;
    let current_units = third.units().into_iter().collect::<BTreeSet<_>>();
    assert_eq!(node.installed_partitions(), current_units);
    (node, grown_again, kept)
}

#[nervix_primitives::test]
async fn a_node_installs_the_second_growth_of_a_topic_that_began_with_one_partition() {
    let [first, second, third] = [1u16, 4, 8].map(inherited);
    let initial = first_epoch(first);
    let grown = changed_epoch(first, second);
    let node = TestNode::start().await;
    node.apply(&scheduled(&initial)).await;

    let dormant = inherited_tenant("dormant", 0, &initial);
    node.place(&dormant, at(1))
        .await
        .assured("the single partition places a dormant key");

    let in_force = scheduled(&grown);
    node.apply(&in_force).await;
    node.activate().await;

    let decided = crate::registry::partition_epochs::PartitionEpochs::decide(
        Some(&in_force),
        &BTreeMap::from([(by_tenant(), third)]),
        &nervix_models::PartitionTopology::default(),
        &BTreeSet::new(),
        &BTreeSet::from([by_tenant()]),
    );
    let kept = decided.holding_units(&by_tenant());
    assert_eq!(kept, vec![Unit::SINGLE]);

    let grown_again = ParametrizerPartitionEpoch::changed(Some(&grown), second, third);
    let plan = scheduled_with_kept(&grown_again, &kept);
    node.runtime
        .apply_cluster_schedule(&local(), &ClusterSchedule::from_iter([plan]))
        .await
        .assured("the node installs the second growth from one partition");
    node.activate().await;

    // Unit::SINGLE has no share of MAX BRANCHES, keeps its existing key, and rejects new placements.
    node.owner(Unit::SINGLE, |owner| {
        assert_eq!(owner.limit, None);
        assert!(owner.registry.contains_key(&dormant));
        assert!(owner.trim_to_limit(None).is_none());
        let transition = &owner
            .transition
            .as_ref()
            .assured("the lingering single unit stays in the transition")
            .unit;
        assert!(!transition.is_current_unit());
        assert!(transition.is_previous_unit());
    })
    .await;

    let rejected = node
        .runtime
        .answer_branch_ownership(
            &local(),
            BranchOwnershipRequest::Place {
                subject: BranchPartitionSubject {
                    domain: domain("default"),
                    parametrizer: by_tenant(),
                    unit: Unit::SINGLE,
                    epoch: grown_again.number,
                },
                key: BranchKey::to_remote_key(&Some(inherited_tenant("newcomer", 0, &grown_again))),
                source: local(),
                request: 1,
                mode: BranchPlaceMode::EvictBusy,
                accepted_at: at(2),
            },
        )
        .await;
    assert!(
        matches!(rejected, Err(RemoteOperationFailure::Rejected { .. })),
        "a lingering holding unit accepts no new placements: {rejected:?}"
    );

    // Run the full install + claim + retirement flow for 1 -> 4 -> 8.
    let (_node, _epoch, kept) = assert_node_installs_second_growth([1, 4, 8]).await;
    assert_eq!(kept, vec![Unit::SINGLE]);
}

#[nervix_primitives::test]
async fn a_node_installs_the_second_growth_of_a_topic_that_began_with_two_partitions() {
    let (_node, _epoch, kept) = assert_node_installs_second_growth([2, 4, 8]).await;
    assert!(kept.is_empty());
}
