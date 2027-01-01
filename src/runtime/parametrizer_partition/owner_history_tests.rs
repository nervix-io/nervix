//! The owner history a parametrizer partition stores its registry in, as that history goes on.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the registry a partition's owner stores once its node learned that another
//!   node owns the partition, also when a new partition epoch began with that owner, and once its
//!   own ownership went on in a later history, in which the node offers the registry again. Also of
//!   what an owner still answers and tells the nodes that follow it once the node keeps the registry
//!   of the owner that replaced it, of which one of two owners on one node stores the registry,
//!   until the change that began the later one is over or failed, and of what an owner notes of the
//!   registry it begins with.
//! - **Depends on.** The production owner histories, the installation, rollback and stop of a
//!   partition's service, a state store and a loopback cluster of one node.
//! - **Must not know.** How a replica compares registries, or how a promoted one is chosen.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use nervix_checkpoint_replication::AnnouncerStep;
use nervix_execution::Executor;
use nervix_interconnect::{
    PartitionClaimOutcome, PartitionClaimSubject, PartitionTransitionAnswer, RemoteOperationFailure,
};
use nervix_models::{
    CheckpointLineage, ClusterSchedule, ParametrizerPartitionEpoch, ResolvedParametrizerPartitions,
    ScheduledDomain,
};

use super::{
    tests::{at, tenant},
    *,
};
use crate::{
    registry::PlannedClusterRevision,
    runtime::{
        RuntimeEnvironment, RuntimeSettings, RuntimeStatePlacement, decode_branch_lru_snapshot,
        test_fixtures::{
            attach_loopback_cluster, branch_lifecycle_snapshot, domain,
            install_unpaced_test_domain, named, scheduled_single_partition,
        },
    },
};

/// The owner history the partition's service begins in.
const FIRST_HISTORY: CheckpointLineage = CheckpointLineage::new(10);

/// The owner history that follows [`FIRST_HISTORY`], of the same owner or of another one.
const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(11);

/// The node that owns the partition first.
const LOCAL: &str = "node-1";

/// Another node of the cluster.
const OTHER: &str = "node-2";

/// The one partition of `by_tenant`, which `node-1` owns since [`FIRST_HISTORY`] and installed as
/// its schedule asks.
struct OwnedPartition {
    runtime: Runtime,
    domain: DomainName,
    _directory: tempfile::TempDir,
}

impl OwnedPartition {
    async fn new() -> Self {
        let directory = tempfile::tempdir().expect("the state directory opens");
        let database = fjall::Database::builder(directory.path())
            .open()
            .expect("the state database opens");
        let environment = RuntimeEnvironment {
            db: Some(database),
            ..RuntimeEnvironment::transient(Executor::default())
        };
        let settings = RuntimeSettings::resolve(Some(Duration::from_secs(60)), None)
            .expect("the runtime settings declare no validation");
        let runtime = Runtime::with_environment(environment, settings)
            .expect("the runtime opens its state store");
        let local = named::<ClusterNodeName>(LOCAL);
        attach_loopback_cluster(&runtime, &local).await;
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let partition = Self {
            runtime,
            domain,
            _directory: directory,
        };
        let schedule = partition.learn_owner(LOCAL, FIRST_HISTORY);
        partition.install(&schedule).await;
        partition
    }

    /// Makes this node learn that `owner` owns the partition since `history`, as a node does first
    /// when it applies a schedule. A partition the node lost still decides here then.
    fn learn_owner(&self, owner: &str, history: CheckpointLineage) -> PlannedClusterRevision {
        self.learn(scheduled_single_partition(&self.domain, owner), history)
    }

    /// Makes this node learn that the owner `scheduled` names owns the partition since `history`.
    fn learn(
        &self,
        scheduled: ScheduledDomain,
        history: CheckpointLineage,
    ) -> PlannedClusterRevision {
        let schedule = PlannedClusterRevision::of(&ClusterSchedule::from_iter([scheduled]))
            .expect("the schedule of the parametrizer is complete");
        self.runtime.install_checkpoint_lineages(
            &BTreeMap::from([(self.unit(), history)]),
            &schedule,
            &named(LOCAL),
        );
        schedule
    }

    /// Installs what `schedule` says this node keeps of the partition, as a node does once it has
    /// learned the partition's owner.
    async fn install(&self, schedule: &PlannedClusterRevision) {
        let revision = &schedule
            .domains
            .get(&self.domain)
            .expect("the schedule holds the partition's domain")
            .revision;
        self.runtime.install_state_identities(revision);
        self.runtime
            .install_parametrizer_partitions(&self.domain, revision, &named(LOCAL))
            .await
            .expect("the node installs what it keeps of the partition");
    }

    /// Begins the epoch after the partition's first, which `owner` decides about since `history`.
    /// The service of the epoch before stays beside it, for the nodes that still run the schedule
    /// before.
    async fn begin_next_epoch(&self, owner: &str, history: CheckpointLineage) {
        let next_epoch = ParametrizerPartitionEpoch::settled_change(
            None,
            ResolvedParametrizerPartitions::Direct(nonzero_ext::nonzero!(1u16)),
        );
        let scheduled = scheduled_single_partition(&self.domain, owner)
            .with_partition_epochs(BTreeMap::from([(named("by_tenant"), next_epoch)]));
        let schedule = self.learn(scheduled, history);
        self.install(&schedule).await;
    }

    fn unit(&self) -> DomainNodeUnitRef {
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                self.domain.clone(),
                ModelKind::Parametrizer,
                named::<ModelName>("by_tenant"),
            ),
            Unit::SINGLE,
        )
    }

    /// The service of the partition that the schedule installed last names.
    fn service(&self) -> Arc<ParametrizerPartitionService> {
        self.runtime
            .inner
            .parametrizer_partitions
            .get(&self.unit())
            .expect("the partition's service is installed")
            .clone()
    }

    /// What the owner that decides in the installed service began with.
    async fn owners_start(&self) -> BranchTableStart {
        let service = self.service();
        let owner = service.owner.lock().await;
        let owner = owner.as_ref().expect("this node owns the partition");
        owner.start
    }

    /// Creates the branch of `key`, as the partition does for the key's first record.
    async fn create(&self, key: &str) {
        let service = self.service();
        TestBranchPartition { service }
            .place(&tenant(key), at(1))
            .await;
    }

    /// Stores the registry of the owner that decides in `service`, as its maintenance does.
    async fn save(&self, service: &ParametrizerPartitionService) -> RegistrySave {
        let mut owner = service.owner.lock().await;
        let owner = owner
            .as_mut()
            .expect("the service still decides about the partition's branches");
        self.runtime
            .persist_partition_registry(owner)
            .expect("a registry the node did not keep is no failure of its store")
    }

    /// Stops the partition's service, which stores its registry last.
    async fn stop(&self) {
        self.runtime
            .stop_parametrizer_partition_services(&self.domain)
            .await;
    }

    fn placement(&self) -> RuntimeStatePlacement {
        self.runtime
            .owner_state_placement_for_unit(
                &self.domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Parametrizer,
                named::<ModelName>("by_tenant"),
                Unit::SINGLE,
                None,
            )
            .expect("the published schedule places the partition's registry")
    }

    /// Leaves this node the registry another owner formed in [`LATER_HISTORY`], which names each
    /// of `keys` and is the owner's first, as the replica of that owner stores it.
    fn keep_new_owners_registry(&self, keys: &[&str]) {
        let branches = keys.iter().map(|key| Some(tenant(key))).collect::<Vec<_>>();
        let registry = PersistedRuntimeStateEntry {
            lineage: LATER_HISTORY,
            ..branch_lifecycle_snapshot(1, &branches)
        };
        let written = self
            .runtime
            .inner
            .state_store
            .as_ref()
            .expect("the runtime has a state store")
            .persist_captured_snapshot(&self.placement(), &registry)
            .expect("the state store takes the new owner's registry");
        assert!(written, "the new owner's registry is the later one");
    }

    /// The number of the stored registry in its history.
    fn stored_revision(&self) -> Option<u64> {
        let stored = self
            .runtime
            .stored_runtime_state_snapshot(&self.placement())
            .expect("the state store reads the registry")?;
        Some(stored.lsm)
    }

    /// The history the stored registry was formed in, and the branches it names.
    fn stored(&self) -> Option<(CheckpointLineage, BTreeSet<String>)> {
        let stored = self
            .runtime
            .stored_runtime_state_snapshot(&self.placement())
            .expect("the state store reads the registry")?;
        let branches = decode_branch_lru_snapshot(&stored.payload)
            .expect("the registry decodes")
            .into_iter()
            .map(|entry| {
                let key = entry.key.expect("a partition's branches have keys");
                key.as_str().to_string()
            })
            .collect();
        Some((stored.lineage, branches))
    }
}

fn naming(
    history: CheckpointLineage,
    keys: &[&str],
) -> Option<(CheckpointLineage, BTreeSet<String>)> {
    let branches = keys
        .iter()
        .map(|key| tenant(key).as_str().to_string())
        .collect();
    Some((history, branches))
}

/// A node learns that another node owns the partition while its own service still decides here. The
/// registry that service stores from then on belongs to its own time as owner: marked as the new
/// owner's, it would win against the new owner's registry once this node keeps that one's copy.
#[nervix_primitives::test]
async fn a_partition_another_node_took_over_stores_its_registry_in_its_own_history() {
    let partition = OwnedPartition::new().await;
    partition.create("alpha").await;

    partition.learn_owner(OTHER, LATER_HISTORY);
    partition.create("gamma").await;
    partition.stop().await;

    assert_eq!(
        partition.stored(),
        naming(FIRST_HISTORY, &["alpha", "gamma"])
    );
}

/// An owner that stays goes on into a later history of its own with the partition it decides
/// about, so the registry it stores from then on belongs to that history.
#[nervix_primitives::test]
async fn a_partition_whose_owner_stays_stores_its_registry_in_the_later_history() {
    let partition = OwnedPartition::new().await;
    partition.create("alpha").await;

    partition.learn_owner(LOCAL, LATER_HISTORY);
    partition.create("gamma").await;
    partition.stop().await;

    assert_eq!(
        partition.stored(),
        naming(LATER_HISTORY, &["alpha", "gamma"])
    );
}

/// Nothing of the registry changes as its owner goes on in a later history, so the partition itself
/// has no reason to store or offer it again. The node offers it in that history all the same: what
/// its replicas confirmed, or were just about to hear of, belongs to the history before.
#[nervix_primitives::test]
async fn a_partitions_registry_is_offered_again_as_its_owner_goes_on_in_a_later_history() {
    let partition = OwnedPartition::new().await;
    partition.create("alpha").await;
    let saved = partition.save(&partition.service()).await;
    assert_eq!(saved, RegistrySave::Stored);

    partition.learn_owner(LOCAL, LATER_HISTORY);

    // The announcers the node started end first, so that none is left to answer for a later one.
    let announcers = &partition.runtime.inner.state_replication_tasks;
    announcers.close();
    announcers.wait().await;
    let lifecycle = partition
        .runtime
        .branch_lifecycle(&partition.placement())
        .expect("the node holds the registry that names the partition's first branch");
    let held = lifecycle
        .latest()
        .expect("the node holds the registry that names the partition's first branch")
        .revision();
    assert_eq!(held.lineage, LATER_HISTORY);
    let replica = named::<ClusterNodeName>(OTHER);
    let mut announcer = lifecycle
        .replication()
        .offer_again(&replica)
        .expect("the node offered the registry in the later history");
    assert_eq!(announcer.replica(), &replica);
    assert_eq!(announcer.lineage(), Some(LATER_HISTORY));
    assert_eq!(
        announcer.next(|| true),
        AnnouncerStep::Offer { revision: held.lsm }
    );
}

/// A new partition epoch leaves the service of the epoch before in place, for the entry points that
/// still run the schedule before, and that service goes on storing its registry. When the new epoch
/// has another owner, that registry still belongs to the time this node owned the partition.
#[nervix_primitives::test]
async fn a_partition_of_the_epoch_before_stores_its_registry_in_its_own_history() {
    let partition = OwnedPartition::new().await;
    partition.create("alpha").await;
    let before = partition.service();

    partition.begin_next_epoch(OTHER, LATER_HISTORY).await;
    let service = before.clone();
    TestBranchPartition { service }
        .place(&tenant("gamma"), at(1))
        .await;

    assert_eq!(partition.save(&before).await, RegistrySave::Stored);
    assert_eq!(
        partition.stored(),
        naming(FIRST_HISTORY, &["alpha", "gamma"])
    );
}

/// A new partition epoch can leave the partition with this node. The owner of the epoch before goes
/// on deciding for the entry points that still run the schedule before, and the next owner counts
/// the revisions of the registry on from the same one. A replica goes by that number alone, and so
/// does a claim that waits until the registry is stored. So no registry of the former owner may
/// pass for one of the next.
#[nervix_primitives::test]
async fn only_the_next_owner_stores_the_registry_that_two_owners_on_a_node_go_on_from() {
    let partition = OwnedPartition::new().await;
    partition.create("alpha").await;
    let before = partition.service();
    partition.begin_next_epoch(LOCAL, FIRST_HISTORY).await;

    for key in ["gamma", "delta"] {
        let service = before.clone();
        TestBranchPartition { service }
            .place(&tenant(key), at(1))
            .await;
    }
    assert_eq!(partition.save(&before).await, RegistrySave::Superseded);
    partition.create("beta").await;
    let next = partition.service();
    assert_eq!(partition.save(&next).await, RegistrySave::Stored);

    assert_eq!(
        partition.stored(),
        naming(FIRST_HISTORY, &["alpha", "beta"])
    );
}

/// A change of the schedule can fail after the owner it began has stored registries. The owner of
/// the epoch before then decides alone again, and the replicas can have any registry that the other
/// one stored. They take only a later one, so the owner that is back goes on after all of them. It
/// stores its registry at once, because it stored none while the other owner was in its place.
#[nervix_primitives::test]
async fn an_owner_that_is_back_after_a_failed_change_goes_on_after_what_the_other_one_stored() {
    let partition = OwnedPartition::new().await;
    partition.create("alpha").await;
    let owner = partition.service();
    assert_eq!(partition.save(&owner).await, RegistrySave::Stored);
    let before = partition
        .runtime
        .snapshot_parametrizer_partition_services(&partition.domain);
    partition.begin_next_epoch(LOCAL, FIRST_HISTORY).await;
    for key in ["beta", "gamma"] {
        partition.create(key).await;
    }
    let other = partition.service();
    assert_eq!(partition.save(&other).await, RegistrySave::Stored);
    let last_of_the_other = partition.stored_revision();
    // An entry point on a node that still runs the schedule before the change has a new branch.
    let service = owner.clone();
    TestBranchPartition { service }
        .place(&tenant("delta"), at(1))
        .await;

    partition
        .runtime
        .restore_parametrizer_partition_services(&partition.domain, before)
        .await;

    assert!(Arc::ptr_eq(&partition.service(), &owner));
    assert_eq!(
        partition.stored(),
        naming(FIRST_HISTORY, &["alpha", "delta"])
    );
    assert!(partition.stored_revision() > last_of_the_other);
    partition.create("epsilon").await;
    assert_eq!(partition.save(&owner).await, RegistrySave::Stored);
    assert_eq!(
        partition.stored(),
        naming(FIRST_HISTORY, &["alpha", "delta", "epsilon"])
    );
}

/// The node keeps the registry of the owner that replaced it as soon as it is that owner's replica.
/// A registry the replaced owner forms after that is not stored, however often it tries.
#[nervix_primitives::test]
async fn a_partition_never_counts_its_registry_as_stored_once_the_node_keeps_the_new_owners() {
    let partition = OwnedPartition::new().await;
    partition.create("alpha").await;
    partition.learn_owner(OTHER, LATER_HISTORY);
    partition.keep_new_owners_registry(&["alpha", "beta"]);

    let service = partition.service();
    for _ in 0..2 {
        let saved = partition.save(&service).await;
        assert_eq!(saved, RegistrySave::Superseded);
    }

    assert_eq!(
        partition.stored(),
        naming(LATER_HISTORY, &["alpha", "beta"])
    );
}

/// The nodes that still run the schedule of the replaced owner follow its decisions until they
/// apply the new one, so they learn of a branch it ended although its registry is not stored.
#[nervix_primitives::test]
async fn a_replaced_partition_still_tells_its_followers_which_branches_it_ended() {
    let partition = OwnedPartition::new().await;
    partition.create("alpha").await;
    partition.learn_owner(OTHER, LATER_HISTORY);
    partition.keep_new_owners_registry(&["alpha", "beta"]);

    let service = partition.service();
    let mut owner = service.owner.lock().await;
    let owner = owner
        .as_mut()
        .expect("the replaced owner still decides about its branches");
    let day = at(24 * 60 * 60 * 1000);
    let ended = owner
        .expire(day)
        .expect("a branch idle for longer than its lifetime ends");
    let told = partition
        .runtime
        .publish_partition_removals(&service, owner, ended, BranchEvictionReason::Ttl)
        .await;

    assert!(told, "the followers of the replaced owner get its decision");
    assert!(service.view.load().entry(&tenant("alpha")).is_none());
}

/// A claimant forgets the claimed key at its holder once the claim is settled. A holder that was
/// replaced settles nothing: the registry of its successor never learned of the claim, and the
/// successor answers for its keys.
#[nervix_primitives::test]
async fn a_replaced_partition_answers_no_claim_of_its_keys() {
    let partition = OwnedPartition::new().await;
    partition.create("alpha").await;
    let key = tenant("alpha");
    let service = partition.service();
    let current = RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
        nonzero_ext::nonzero!(2u16),
    ));
    let subject = PartitionClaimSubject {
        domain: partition.domain.clone(),
        entity: NodeRef::new(ModelKind::Parametrizer, named::<ModelName>("by_tenant")),
        epoch: service.subject.epoch,
        holder: Unit::SINGLE,
        claimant: current
            .unit_of(&Some(key.clone()))
            .expect("the key lies in one of the two partitions"),
    };
    {
        let mut owner = service.owner.lock().await;
        let owner = owner.as_mut().expect("the node owns the partition");
        owner.transition = Some(OwnerTransition::begin(
            &partition.runtime,
            &service.subject,
            UnitPartitionTransition {
                parametrizer: service.subject.parametrizer.clone(),
                epoch: service.subject.epoch,
                current,
                previous: RelayPartitioning::Whole,
                holding: Default::default(),
                unit: Unit::SINGLE,
            },
            Arc::default(),
            &owner.registry,
        ));
    }
    let answer = |step| {
        let key = Some(key.clone());
        partition
            .runtime
            .answer_parametrizer_partition_claim(&subject, key, step)
    };
    let released = answer(PartitionClaimStep::Release)
        .await
        .expect("the partition's owner releases its key");
    assert!(
        matches!(
            released,
            PartitionTransitionAnswer::Claim(PartitionClaimOutcome::Released { .. })
        ),
        "the owner hands the key's branch over, found {released:?}"
    );

    partition.learn_owner(OTHER, LATER_HISTORY);
    partition.keep_new_owners_registry(&["alpha", "beta"]);
    for _ in 0..2 {
        let forgotten = answer(PartitionClaimStep::Forget(
            nervix_interconnect::PartitionForgetConfirmation::Replicated,
        ))
        .await;
        assert!(
            matches!(forgotten, Err(RemoteOperationFailure::NotReady { .. })),
            "the claimant asks the key's present owner, found {forgotten:?}"
        );
        // The nodes that still follow the replaced owner learn that it forgot the key, which
        // settles nothing for a claimant that asks again.
        let mut owner = service.owner.lock().await;
        let owner = owner
            .as_mut()
            .expect("the replaced owner still decides here");
        service
            .publish_table(
                owner,
                None,
                &partition.runtime.former_views(&service),
                &partition.runtime,
            )
            .await
            .expect("the replaced owner tells its followers what it decided");
    }
    assert_eq!(
        partition.stored(),
        naming(LATER_HISTORY, &["alpha", "beta"])
    );
}

/// Every table an owner sends says what the owner began with. That tells the other nodes which
/// branches it never knew. The partition's first owner began with an empty registry. When it has
/// stopped, the next one goes on from the registry that this node stored last.
#[nervix_primitives::test]
async fn an_owner_notes_the_registry_it_goes_on_from() {
    let partition = OwnedPartition::new().await;
    let first = partition.owners_start().await;
    assert_eq!(first.lineage, FIRST_HISTORY);
    assert_eq!(first.revision, 0);
    let first_began = first.at.expect("the domain runs on this node");

    for key in ["alpha", "beta"] {
        partition.create(key).await;
    }
    partition.stop().await;
    let schedule = partition.learn_owner(LOCAL, LATER_HISTORY);
    partition.install(&schedule).await;

    let next = partition.owners_start().await;
    assert_eq!(next.lineage, LATER_HISTORY);
    assert_eq!(Some(next.revision), partition.stored_revision());
    assert!(next.at.expect("the domain runs on this node") >= first_began);
}

/// A new partition epoch can leave the partition with this node. Its owner takes everything from
/// the one before it, also what the registry has not stored yet, so nothing of it can be lost.
#[nervix_primitives::test]
async fn an_owner_that_takes_over_from_one_on_its_node_keeps_what_that_one_began_with() {
    let partition = OwnedPartition::new().await;
    let start = partition.owners_start().await;
    partition.create("alpha").await;

    partition.begin_next_epoch(LOCAL, LATER_HISTORY).await;

    assert_eq!(partition.owners_start().await, start);
}
