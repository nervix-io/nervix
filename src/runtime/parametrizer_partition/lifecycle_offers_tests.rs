//! A parametrizer partition owner's offers of its registry as branches are created.
//!
//! Layer: test harness.
//! - **Owns.** The pacing of the registry offers a partition owner makes as its table creates
//!   branches, the store that comes before each, the wait for its first replica, the end of the
//!   offers once an offer finds no owner, and what a sync that asks for the registry gets.
//! - **Depends on.** The production offer task, a partition owner service, a state store, the save
//!   requests of a unit's writers and a loopback cluster of one node.
//! - **Must not know.** How a replica fetches or installs the registry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use nervix_checkpoint_replication::SaveAnswer;
use nervix_execution::Executor;
use nervix_primitives::time::{Instant, sleep, timeout};

use super::{
    super::{
        TestBranchPartition,
        tests::{at, tenant},
    },
    *,
};
use crate::runtime::{
    CheckpointOwners, RuntimeEnvironment, RuntimeSettings, RuntimeStatePlacement,
    ScheduledStateAssignment, ScheduledStateIdentity, decode_branch_lru_snapshot,
    test_fixtures::{attach_loopback_cluster, domain, named},
};

const WAIT: Duration = Duration::from_secs(30);

/// A runtime over a state store in `directory`, attached to a cluster of one node, `node-1`, that
/// owns the one partition of `by_tenant` in `default`, which the committed schedule gives the
/// replicas `replicas`.
async fn owner_with_replicas(
    directory: &tempfile::TempDir,
    replicas: BTreeSet<ClusterNodeName>,
) -> (Runtime, TestBranchPartition) {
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
    let local = named::<ClusterNodeName>("node-1");
    attach_loopback_cluster(&runtime, &local).await;
    let partition = runtime.install_test_owned_branch_partition(
        &domain("default"),
        &named("by_tenant"),
        Unit::SINGLE,
        local,
    );
    assign(&runtime, &partition.service.subject, replicas);
    (runtime, partition)
}

/// Publish the partition's schedule, which names this node as its owner and `replicas` as its
/// replicas.
fn assign(
    runtime: &Runtime,
    subject: &BranchPartitionSubject,
    replicas: BTreeSet<ClusterNodeName>,
) {
    let local = named::<ClusterNodeName>("node-1");
    runtime.publish_state_assignment(
        DomainNodeRef::node_in(
            subject.domain.clone(),
            ModelKind::Parametrizer,
            ModelName::from(&subject.parametrizer),
        ),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                wasm_state_generations: None,
            },
            checkpoint_owners: Some(CheckpointOwners {
                primary: Some(local.clone()),
                executors: BTreeSet::from([local]),
                replicas,
            }),
        },
    );
}

/// The placement of the partition's registry.
fn registry_placement(runtime: &Runtime, partition: &TestBranchPartition) -> RuntimeStatePlacement {
    let subject = &partition.service.subject;
    runtime
        .owner_state_placement_for_unit(
            &subject.domain,
            RuntimeStateKind::BranchLru,
            ModelKind::Parametrizer,
            ModelName::from(&subject.parametrizer),
            subject.unit,
            None,
        )
        .expect("the published schedule places the partition's registry")
}

/// The branches a registry names.
fn named_branches(payload: &[u8]) -> BTreeSet<String> {
    decode_branch_lru_snapshot(payload)
        .expect("the registry decodes")
        .into_iter()
        .map(|entry| {
            let key = entry.key.expect("a partition's branches have keys");
            key.as_str().to_string()
        })
        .collect()
}

/// The branches named by the registry the partition last offered its replicas, or nothing before
/// it offered one.
fn offered(runtime: &Runtime, partition: &TestBranchPartition) -> Option<BTreeSet<String>> {
    let lifecycle = runtime.branch_lifecycle(&registry_placement(runtime, partition))?;
    let offered = lifecycle.offered()?;
    Some(named_branches(&offered.snapshot().payload))
}

/// The branches named by the registry the partition last stored, or nothing before it stored one.
fn stored(runtime: &Runtime, partition: &TestBranchPartition) -> Option<BTreeSet<String>> {
    let snapshot = runtime
        .stored_runtime_state_snapshot(&registry_placement(runtime, partition))
        .expect("the state store reads the registry")?;
    Some(named_branches(&snapshot.payload))
}

/// Wait until the registry the partition offered names `keys`, and check it stored that registry
/// before it offered it.
async fn until_offered(runtime: &Runtime, partition: &TestBranchPartition, keys: &[&str]) {
    let expected: BTreeSet<String> = keys
        .iter()
        .map(|key| tenant(key).as_str().to_string())
        .collect();
    timeout(WAIT, async {
        while offered(runtime, partition).as_ref() != Some(&expected) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the partition offers the registry that names its new branches");
    assert_eq!(
        stored(runtime, partition),
        Some(expected),
        "the partition stores each registry before it offers it"
    );
}

/// A promoted replica of the partition keeps only the branches its registry names, so the owner
/// offers the registry as its first branch is created, and the branches created within an interval
/// of that offer share the next one.
#[nervix_primitives::test]
async fn a_partition_offers_its_new_branches_at_most_once_every_publication_interval() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, partition) = owner_with_replicas(
        &directory,
        BTreeSet::from([named::<ClusterNodeName>("node-2")]),
    )
    .await;
    let _offers = runtime
        .start_partition_lifecycle_offers(&partition.service)
        .expect("the partition's registry has a placement");

    // The first offer comes after this instant, so the second comes no sooner than one interval
    // after it, however slowly this test observes either.
    let before_the_first_offer = Instant::now();
    partition.place(&tenant("acme"), at(1)).await;
    until_offered(&runtime, &partition, &["acme"]).await;
    partition.place(&tenant("beta"), at(2)).await;
    partition.place(&tenant("gamma"), at(3)).await;
    until_offered(&runtime, &partition, &["acme", "beta", "gamma"]).await;
    assert!(
        before_the_first_offer.elapsed() >= *runtime.inner.state_publication_interval.value(),
        "the later branches were offered within an interval of the first offer"
    );
}

/// A partition without a replica offers its registry to nobody. Once an assignment gives it a
/// replica, it offers the registry that names the branches created before.
#[nervix_primitives::test]
async fn a_partition_offers_its_branches_once_an_assignment_gives_it_a_replica() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, partition) = owner_with_replicas(&directory, BTreeSet::new()).await;
    let _offers = runtime
        .start_partition_lifecycle_offers(&partition.service)
        .expect("the partition's registry has a placement");
    partition.place(&tenant("acme"), at(1)).await;
    // The partition has nobody to offer to. Give its task the chance to offer anyway before
    // looking: one publication interval, after which an offer it owed a replica would be due.
    sleep(*runtime.inner.state_publication_interval.value()).await;
    assert_eq!(
        offered(&runtime, &partition),
        None,
        "a partition without a replica has nobody to offer its registry to"
    );

    assign(
        &runtime,
        &partition.service.subject,
        BTreeSet::from([named::<ClusterNodeName>("node-2")]),
    );
    until_offered(&runtime, &partition, &["acme"]).await;
}

/// What the partition's writer answers a sync that asks for the registry.
async fn answer_to_a_sync(saves: &UnitSaves) -> SaveAnswer {
    timeout(WAIT, saves.ask().answer())
        .await
        .expect("the partition answers a sync that asks for its registry")
}

/// A sync does not wait for the partition's next offer. Nor does it need a replica: without one the
/// partition offers its registry to nobody, and stores it only every snapshot interval, a minute
/// here.
#[nervix_primitives::test]
async fn a_partition_stores_and_offers_its_registry_at_once_when_a_sync_asks() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, partition) = owner_with_replicas(&directory, BTreeSet::new()).await;
    let _offers = runtime
        .start_partition_lifecycle_offers(&partition.service)
        .expect("the partition's registry has a placement");
    partition.place(&tenant("acme"), at(1)).await;

    assert_eq!(
        answer_to_a_sync(&partition.service.saves).await,
        SaveAnswer::Saved
    );
    let expected = Some(BTreeSet::from([tenant("acme").as_str().to_string()]));
    assert_eq!(stored(&runtime, &partition), expected);
    assert_eq!(offered(&runtime, &partition), expected);
}

/// A restarted owner restores its registry from its storage and offers it only once it changes, so
/// a replica that lacks it would never be sent it. A sync has the owner offer it as it stands, under
/// the owner run it belongs to now.
#[nervix_primitives::test]
async fn a_partition_offers_a_registry_it_restored_once_a_sync_asks() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, partition) = owner_with_replicas(&directory, BTreeSet::new()).await;
    partition.place(&tenant("acme"), at(1)).await;
    {
        let mut guard = partition.service.owner.lock().await;
        let owner = guard.as_mut().expect("this node owns the partition");
        // What a restart leaves: the registry is stored and nothing of it was offered since.
        owner.last_persisted_lsm = owner.registry.version();
    }
    let _offers = runtime
        .start_partition_lifecycle_offers(&partition.service)
        .expect("the partition's registry has a placement");
    assert_eq!(offered(&runtime, &partition), None);

    assert_eq!(
        answer_to_a_sync(&partition.service.saves).await,
        SaveAnswer::Saved
    );
    let expected = Some(BTreeSet::from([tenant("acme").as_str().to_string()]));
    assert_eq!(offered(&runtime, &partition), expected);
    assert_eq!(stored(&runtime, &partition), expected);
}

/// A partition that never held a branch has no registry to store, and a sync of it is answered all
/// the same.
#[nervix_primitives::test]
async fn a_partition_without_a_branch_answers_a_sync_with_nothing_to_store() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, partition) = owner_with_replicas(&directory, BTreeSet::new()).await;
    let _offers = runtime
        .start_partition_lifecycle_offers(&partition.service)
        .expect("the partition's registry has a placement");

    assert_eq!(
        answer_to_a_sync(&partition.service.saves).await,
        SaveAnswer::Saved
    );
    assert_eq!(stored(&runtime, &partition), None);
    assert_eq!(offered(&runtime, &partition), None);
}

/// The registry of a partition this node does not own: it has a replica, but neither an offer nor a
/// sync finds an owner whose registry it could store.
struct UnownedRegistry;

impl RegistryOffers for UnownedRegistry {
    fn audience(&self) -> LifecycleAudience {
        LifecycleAudience::Replicas
    }

    async fn offer(&self) -> Option<u64> {
        None
    }

    async fn save(&self) -> AskedRegistrySave {
        AskedRegistrySave::Unowned
    }

    fn interval(&self) -> Duration {
        Duration::ZERO
    }
}

/// A follow whose offer finds no owner of the partition on this node ends, rather than owing that
/// offer for ever.
#[nervix_primitives::test]
async fn the_follow_of_a_partition_ends_once_an_offer_finds_no_owner() {
    let (creations, created) = watch::channel(1_u64);
    let follow = follow_partition_creations(created, UnownedRegistry, UnitSaves::default().join());
    timeout(WAIT, follow)
        .await
        .expect("the follow ends once an offer finds no owner of the partition");
    // The count stays open until the follow ended, so the missing owner alone ended it.
    drop(creations);
}

/// A sync that asks a partition whose owner left this node is told that nobody saved the registry,
/// so it looks the partition up again rather than waiting for a save that never comes.
#[nervix_primitives::test]
async fn a_sync_learns_that_the_partition_has_no_owner_here() {
    let (_creations, created) = watch::channel(0_u64);
    let saves = UnitSaves::default();
    let follow = nervix_primitives::task::spawn(follow_partition_creations(
        created,
        UnownedRegistry,
        saves.join(),
    ));

    assert_eq!(answer_to_a_sync(&saves).await, SaveAnswer::Interrupted);
    timeout(WAIT, follow)
        .await
        .expect("the follow of a partition without an owner ends")
        .expect("the follow does not panic");
}

/// The registry of a partition whose node cannot store it.
struct UnstorableRegistry;

impl RegistryOffers for UnstorableRegistry {
    fn audience(&self) -> LifecycleAudience {
        LifecycleAudience::NoPublishedState
    }

    async fn offer(&self) -> Option<u64> {
        None
    }

    async fn save(&self) -> AskedRegistrySave {
        AskedRegistrySave::Failed
    }

    fn interval(&self) -> Duration {
        Duration::ZERO
    }
}

/// A sync is told when the registry could not be stored, and the partition goes on: it answers the
/// next sync too.
#[nervix_primitives::test]
async fn a_sync_learns_that_the_registry_could_not_be_stored() {
    let (_creations, created) = watch::channel(0_u64);
    let saves = UnitSaves::default();
    let follow = nervix_primitives::task::spawn(follow_partition_creations(
        created,
        UnstorableRegistry,
        saves.join(),
    ));

    for _ in 0..2 {
        assert_eq!(answer_to_a_sync(&saves).await, SaveAnswer::Failed);
    }
    follow.abort();
}
