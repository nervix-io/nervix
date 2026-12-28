//! Public snapshot receive scenarios using identities from the archive's validated descriptors.
//! Layer: test harness.
//! Owns: bounded long branch keys, complete archived placement selection, and following the copies
//! that replicas take of running branches.
//! Depends on: public archives, the authenticated snapshot probe and the scenario's fault controls.
//! Must not know: runtime placement maps or native checkpoint encoding.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_backup::{BranchLifecycleRecord, DescribedDomain, DescribedRuntimeState};
use nervix_interconnect::{RuntimeState, RuntimeStateKind, StatePlacementEnvelope};
use nervix_models::{BranchKeyFields, ModelKind, Unit};

use super::*;
use crate::common::cluster::{ArchivedBranchList, ExpectedBranchCheckpoints, node_name};

mod new_replica;

/// Bounds the wait for a list of branches that its owner publishes every snapshot interval.
const PUBLISHED_LIFECYCLE_WAIT: Duration = Duration::from_secs(90);

#[then(
    expr = "in a multi-node cluster backup {string} inferencer {string} is installed on its \
            scheduled owner and replicas"
)]
async fn restored_inferencer_replicas(world: &mut ScenarioWorld, file: String, inferencer: String) {
    if world.cluster().node_ids().len() == 1 {
        return;
    }
    let archive = described_archive(archive_path(world, &file)).await;
    let mut placements = Vec::new();
    for state in archive.domains.iter().flat_map(|domain| &domain.state) {
        if let DescribedRuntimeState::Inferencer { descriptor, .. } = state {
            if descriptor.entity.as_str() != inferencer {
                continue;
            }
            placements.push((
                StatePlacementEnvelope {
                    domain: scenario_domain(world, &world.domain),
                    state: RuntimeState::Inferencer {
                        schema: descriptor.schema,
                        model: descriptor.model,
                    },
                    kind: ModelKind::Inferencer,
                    identifier: descriptor.entity.clone(),
                    unit: descriptor.unit,
                    branch_key: descriptor
                        .branch
                        .clone()
                        .map_fields(nervix_backup::StateField::into_remote),
                },
                descriptor.revision,
            ));
        }
    }
    assert_eq!(
        placements.len(),
        2,
        "the source archive names both inference tensor frames"
    );
    let leader = current_leader_node(world).await;
    let status = world
        .cluster()
        .run_command(&leader, &world.domain, "SHOW CLUSTER STATUS;")
        .await
        .assured("the restored schedule is publicly visible");
    let ScheduledPlacement { owner, replicas } =
        ScheduledPlacement::from_status(&status, &world.domain, "inferencer", &inferencer)
            .assured("the restored inference unit is scheduled");
    let Some(owner) = owner else {
        panic!("the restored inference unit must have an owner, got: {status}");
    };
    assert!(
        !replicas.is_empty(),
        "the three-node restore installs a replica"
    );
    assert_ne!(
        owner, leader,
        "the restore coordinator installs on a remote owner"
    );
    world
        .cluster()
        .verify_installed_inferencer_checkpoints(owner, &replicas, placements)
        .await
        .assured(
            "the installed owner and replicas contain both complete archived frames before START",
        );
}

#[given(expr = "two snapshot tenant placeholders contain {int} bytes each")]
fn snapshot_tenant_placeholders(world: &mut ScenarioWorld, bytes: usize) {
    assert!((1000..=3000).contains(&bytes));
    world
        .placeholders
        .insert("snapshot_alpha".to_owned(), "a".repeat(bytes));
    world
        .placeholders
        .insert("snapshot_beta".to_owned(), "b".repeat(bytes));
}

#[then(
    expr = "snapshot checkpoints in backup {string} wait for overlapping receive memory on node \
            {string} and transfer completely after release"
)]
async fn snapshot_receive_admission(world: &mut ScenarioWorld, file: String, node: String) {
    let archive = described_archive(archive_path(world, &file)).await;
    let domain = scenario_domain(world, &world.domain);
    let entry = archive
        .domains
        .iter()
        .find(|entry| entry.record.domain == domain)
        .assured("the archive contains the populated domain");
    let mut placements = Vec::new();
    for state in &entry.state {
        if let DescribedRuntimeState::Deduplicator { descriptor, .. } = state {
            assert_eq!(
                descriptor.keys, 2,
                "both interleaved rows survive in each branch"
            );
            assert!(
                descriptor.branch.is_parametrized(),
                "the fixture state is parametrized"
            );
            placements.push(StatePlacementEnvelope {
                domain: descriptor.domain.clone(),
                state: RuntimeState::Deduplicator {
                    schema: descriptor.schema,
                },
                kind: ModelKind::Deduplicator,
                identifier: descriptor.entity.clone(),
                unit: descriptor.unit,
                branch_key: descriptor
                    .branch
                    .clone()
                    .map_fields(nervix_backup::StateField::into_remote),
            });
        }
    }
    assert_eq!(
        placements.len(),
        2,
        "both tenant checkpoint identities are archived"
    );
    world
        .cluster()
        .verify_snapshot_receive_admission(&node, placements)
        .await
        .assured(
            "both actual snapshot receivers wait while the class is full and recover complete \
             checkpoints",
        );
}

/// The list of branches that survives the loss of a processor's owner, beside the copies of both its
/// branches that a replica holds.
///
/// The parametrizer's partition keeps the list, and the list reaches a replica apart from the
/// processor's copies. A promoted replica continues only the branches the list names.
#[derive(Debug, Clone, Copy)]
enum SurvivingBranchList {
    /// The list names both branches.
    Current,
    /// The list is an earlier revision than the one that names both branches.
    Older,
}

/// The archive supplies the production lifecycle identity without reconstructing a schema digest.
/// Complete checkpoint bytes are then observed through authenticated checkpoint requests.
#[given(
    expr = "inferencer {string} has complete checkpoints for both branches on replica {string} of \
            owner {string}"
)]
async fn inferencer_replica_checkpoints(
    world: &mut ScenarioWorld,
    entity: String,
    replica: String,
    owner: String,
) {
    branch_replica_checkpoints(
        world,
        ModelKind::Inferencer,
        entity,
        replica,
        owner,
        None,
        SurvivingBranchList::Current,
    )
    .await;
}

#[given(
    expr = "window processor {string} has complete checkpoints for both branches on replica \
            {string} of owner {string}"
)]
async fn window_replica_checkpoints(
    world: &mut ScenarioWorld,
    entity: String,
    replica: String,
    owner: String,
) {
    branch_replica_checkpoints(
        world,
        ModelKind::WindowProcessor,
        entity,
        replica,
        owner,
        None,
        SurvivingBranchList::Current,
    )
    .await;
}

#[given(
    expr = "deduplicator {string} has complete checkpoints for both branches on replica {string} \
            of owner {string}"
)]
async fn deduplicator_replica_checkpoints(
    world: &mut ScenarioWorld,
    entity: String,
    replica: String,
    owner: String,
) {
    branch_replica_checkpoints(
        world,
        ModelKind::Deduplicator,
        entity,
        replica,
        owner,
        None,
        SurvivingBranchList::Current,
    )
    .await;
}

#[given(
    expr = "reorderer {string} has complete checkpoints for both branches on replica {string} of \
            owner {string}"
)]
async fn reorderer_replica_checkpoints(
    world: &mut ScenarioWorld,
    entity: String,
    replica: String,
    owner: String,
) {
    branch_replica_checkpoints(
        world,
        ModelKind::Reorderer,
        entity,
        replica,
        owner,
        None,
        SurvivingBranchList::Current,
    )
    .await;
}

#[given(
    expr = "window processor {string} has complete checkpoints for both branches on replica \
            {string} of owner {string}, beside an older list of branches"
)]
async fn window_replica_checkpoints_beside_an_older_list(
    world: &mut ScenarioWorld,
    entity: String,
    replica: String,
    owner: String,
) {
    branch_replica_checkpoints(
        world,
        ModelKind::WindowProcessor,
        entity,
        replica,
        owner,
        None,
        SurvivingBranchList::Older,
    )
    .await;
}

#[given(
    expr = "window processor {string} partition {int} has complete checkpoints for both branches \
            on its replica"
)]
async fn window_partition_replica_checkpoints(
    world: &mut ScenarioWorld,
    entity: String,
    partition: u32,
) {
    let status = world
        .last_command_output
        .as_deref()
        .assured("the scenario reads cluster status before checking its replica");
    let unit = Unit::partition(partition);
    let unit_field = unit.status_field();
    let mut placements = status.lines().filter_map(|line| {
        if line
            .split_whitespace()
            .any(|field| field == unit_field.trim())
        {
            ScheduledPlacement::from_status(line, &world.domain, "window_processor", &entity)
        } else {
            None
        }
    });
    let placement = placements
        .next()
        .assured("the configured partition appears in cluster status");
    assert!(
        placements.next().is_none(),
        "the partition has one placement"
    );
    let owner = placement
        .owner
        .assured("the populated window's partition is owned")
        .to_owned();
    let replica = placement
        .replicas
        .first()
        .assured("the cluster was configured for one replica")
        .to_string();
    branch_replica_checkpoints(
        world,
        ModelKind::WindowProcessor,
        entity,
        replica,
        owner,
        Some(unit),
        SurvivingBranchList::Current,
    )
    .await;
}

/// Learns from backups where the two lists that name a correlator's branches are kept, once both
/// lists name two branches in the same lifetimes.
///
/// A backup waits for every record a correlator holds, so this has to run while it holds none.
#[given(expr = "within {string} a backup names both branches of correlator {string}")]
async fn correlator_branches_in_a_backup(
    world: &mut ScenarioWorld,
    within: String,
    entity: String,
) {
    let bound = parse_duration_text(&within).expect("a valid condition bound");
    let deadline = Instant::now() + bound;
    loop {
        nervix_primitives::task::consume_budget().await;
        let leader = current_leader_node(world).await;
        let lifecycles = archived_lifecycles(world, &leader, LifecycleCapture::Paused).await;
        if let Some(branches) =
            ArchivedBranches::of_both(&lifecycles, ModelKind::Correlator, &entity, None)
        {
            world.archived_branches.insert(entity, branches);
            return;
        }
        assert!(
            Instant::now() < deadline,
            "no backup named two branches of correlator {entity:?} within {within}; the last one \
             names {lifecycles:?}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    }
}

#[given(
    expr = "correlator {string} has complete checkpoints for both branches on replica {string} of \
            owner {string}"
)]
async fn correlator_replica_checkpoints(
    world: &mut ScenarioWorld,
    entity: String,
    replica: String,
    owner: String,
) {
    correlator_branch_checkpoints(world, 2, entity, replica, owner).await;
}

#[given(
    expr = "correlator {string} has a complete checkpoint for its only branch with records on \
            replica {string} of owner {string}"
)]
async fn correlator_replica_checkpoint(
    world: &mut ScenarioWorld,
    entity: String,
    replica: String,
    owner: String,
) {
    correlator_branch_checkpoints(world, 1, entity, replica, owner).await;
}

#[given(expr = "correlator {string} has stored checkpoints for both branches on owner {string}")]
async fn correlator_stored_checkpoints(world: &mut ScenarioWorld, entity: String, owner: String) {
    let owner = expand_placeholders(world, &owner);
    let archived = ArchivedBranches::named_before(world, &entity);
    world
        .cluster()
        .wait_for_stored_branch_checkpoints(
            &owner,
            archived.checkpoints(RuntimeStateKind::Correlator, 2),
        )
        .await
        .expect("the owner stores the current publication of both branches");
}

/// Waits until `replica` holds the checkpoints of the `branches` branches that hold records, and
/// until the lists a promoted replica restores them by would survive the loss of `owner`.
async fn correlator_branch_checkpoints(
    world: &mut ScenarioWorld,
    branches: usize,
    entity: String,
    replica: String,
    owner: String,
) {
    let replica = expand_placeholders(world, &replica);
    let owner = expand_placeholders(world, &owner);
    let archived = ArchivedBranches::named_before(world, &entity);
    let cluster = world.cluster();
    cluster
        .wait_for_branch_replica_checkpoints(
            &owner,
            &replica,
            archived.checkpoints(RuntimeStateKind::Correlator, branches),
        )
        .await
        .expect("the replica holds the current publication of every branch with records");
    for list in [&archived.unit, &archived.partition] {
        cluster
            .wait_for_surviving_branch_list(&owner, list)
            .await
            .expect("a promoted replica continues the branches the backup named");
    }
}

/// Waits until the list of branches `parametrizer`'s partition keeps now would survive the loss of
/// `owner`.
#[given(
    expr = "a node other than {string} holds the current list of branches of parametrizer {string}"
)]
async fn branch_list_held_by_another_node(
    world: &mut ScenarioWorld,
    owner: String,
    parametrizer: String,
) {
    let owner = expand_placeholders(world, &owner);
    let lifecycles = archived_lifecycles(world, &owner, LifecycleCapture::Paused).await;
    let list = lifecycles
        .iter()
        .find(|lifecycle| {
            lifecycle.owner_kind == ModelKind::Parametrizer
                && lifecycle.entity.as_str() == parametrizer
        })
        .expect("the parametrizer's list of branches is archived");
    world
        .cluster()
        .wait_for_surviving_branch_list(&owner, &branch_list(list))
        .await
        .expect("another node holds the list the backup names");
}

/// From now on every replica of a parametrizer partition keeps the list of branches it holds, as
/// one does that the owner's newest list has not reached when the owner is lost. Replicas go on
/// taking every other checkpoint.
#[when("replicas keep the lists of branches they hold")]
fn replicas_keep_their_branch_lists(world: &mut ScenarioWorld) {
    world.fault_injection.keep_replicated_branch_lists();
}

/// How a step's backup captures the branch lifecycles it reads.
#[derive(Debug, Clone, Copy)]
enum LifecycleCapture {
    /// The domain pauses, and every owner saves its current lifecycles for the backup.
    Paused,
    /// The domain runs on, and the backup holds the lifecycle each processor published last.
    Running,
}

/// The branch lifecycles a backup taken through `node` captures of the scenario's domain: one for
/// each processor's unit, and the list of branches of each parametrizer partition.
async fn archived_lifecycles(
    world: &mut ScenarioWorld,
    node: &str,
    capture: LifecycleCapture,
) -> Vec<BranchLifecycleRecord> {
    let file = domain_backup(world, node, capture).await;
    lifecycles_of(archived_domain(world, file).await)
}

/// The archive of a backup of the scenario's domain, which the public client takes through `node`.
async fn domain_backup(
    world: &mut ScenarioWorld,
    node: &str,
    capture: LifecycleCapture,
) -> PathBuf {
    let file = archive_path(
        world,
        &format!(
            "branch-lifecycles-{}.nvxb",
            crate::common::raw_session::fresh_execution_reference()
        ),
    );
    let pause = match capture {
        LifecycleCapture::Paused => "",
        LifecycleCapture::Running => " WITHOUT PAUSE",
    };
    let command = format!(
        "BACKUP DOMAIN {} TO '{}'{pause};",
        world.domain,
        file.display()
    );
    world
        .cluster()
        .run_command(node, &world.domain, &command)
        .await
        .expect("the public client captures lifecycle identities");
    file
}

/// What the archive in `file` holds of the scenario's domain.
async fn archived_domain(world: &ScenarioWorld, file: PathBuf) -> DescribedDomain {
    let archive = described_archive(file).await;
    let domain = scenario_domain(world, &world.domain);
    archive
        .domains
        .into_iter()
        .find(|entry| entry.record.domain == domain)
        .expect("the populated domain is archived")
}

/// The branch lifecycles `domain` holds: one for each processor's unit, and the list of branches of
/// each parametrizer partition.
fn lifecycles_of(domain: DescribedDomain) -> Vec<BranchLifecycleRecord> {
    let mut lifecycles = Vec::new();
    for state in domain.state {
        if let DescribedRuntimeState::BranchLifecycle { lifecycle, .. } = state {
            lifecycles.push(lifecycle);
        }
    }
    lifecycles
}

/// The lifecycles of the domain once the one that the running `kind` `entity` published last names
/// both branches of the fixture. The backup that reads them lets the domain run on.
async fn running_lifecycles(
    world: &mut ScenarioWorld,
    owner: &str,
    kind: ModelKind,
    entity: &str,
) -> Vec<BranchLifecycleRecord> {
    let deadline = Instant::now() + PUBLISHED_LIFECYCLE_WAIT;
    loop {
        nervix_primitives::task::consume_budget().await;
        let lifecycles = archived_lifecycles(world, owner, LifecycleCapture::Running).await;
        let named = lifecycles.iter().any(|lifecycle| {
            lifecycle.owner_kind == kind
                && lifecycle.entity.as_str() == entity
                && lifecycle.branches.len() == 2
        });
        if named {
            return lifecycles;
        }
        assert!(
            Instant::now() < deadline,
            "{} '{entity}' published no list of both its branches within \
             {PUBLISHED_LIFECYCLE_WAIT:?}",
            kind.as_str()
        );
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Where the nodes that keep `lifecycle` keep it.
fn lifecycle_placement(lifecycle: &BranchLifecycleRecord) -> StatePlacementEnvelope {
    StatePlacementEnvelope {
        domain: lifecycle.domain.clone(),
        state: RuntimeState::BranchLru {
            schema: lifecycle.schema,
        },
        kind: lifecycle.owner_kind,
        identifier: lifecycle.entity.clone(),
        unit: lifecycle.unit,
        branch_key: BranchKeyFields::Unparametrized,
    }
}

fn branch_list(lifecycle: &BranchLifecycleRecord) -> ArchivedBranchList {
    ArchivedBranchList {
        placement: lifecycle_placement(lifecycle),
        revision: lifecycle.revision,
    }
}

/// Whether `list` names every branch of `lifecycle` in the lifetime `lifecycle` gives it.
fn names_every_branch(list: &BranchLifecycleRecord, lifecycle: &BranchLifecycleRecord) -> bool {
    lifecycle.branches.iter().all(|branch| {
        list.branches
            .iter()
            .any(|listed| listed.key == branch.key && listed.incarnation == branch.incarnation)
    })
}

/// The state that a branch of a processor of `owner_kind` keeps.
fn branch_state_kind(owner_kind: ModelKind) -> RuntimeStateKind {
    match owner_kind {
        ModelKind::Correlator => RuntimeStateKind::Correlator,
        ModelKind::Deduplicator => RuntimeStateKind::Deduplicator,
        ModelKind::Inferencer => RuntimeStateKind::Inferencer,
        ModelKind::Reorderer => RuntimeStateKind::Reorderer,
        ModelKind::WindowProcessor => RuntimeStateKind::WindowProcessor,
        _ => unreachable!("the step names one supported branch checkpoint owner"),
    }
}

/// Where the two lists that name a processor's branches are kept, each at the revision a backup's
/// cut held.
#[derive(Debug)]
pub(crate) struct ArchivedBranches {
    /// The list of the processor's own unit, which a promoted replica restores its branches from.
    unit: ArchivedBranchList,
    /// The list of the parametrizer's partition, which decides which of those branches still live.
    partition: ArchivedBranchList,
}

impl ArchivedBranches {
    /// The lists `lifecycles` holds for `entity`, once its unit names two branches and a partition
    /// lists both of them in the lifetimes they have.
    fn of_both(
        lifecycles: &[BranchLifecycleRecord],
        owner_kind: ModelKind,
        entity: &str,
        wanted_unit: Option<Unit>,
    ) -> Option<Self> {
        let unit = lifecycles.iter().find(|lifecycle| {
            lifecycle.owner_kind == owner_kind
                && lifecycle.entity.as_str() == entity
                && lifecycle.branches.len() == 2
                && wanted_unit.is_none_or(|unit| lifecycle.unit == unit)
        })?;
        let partition = lifecycles.iter().find(|list| {
            list.owner_kind == ModelKind::Parametrizer && names_every_branch(list, unit)
        })?;
        Some(Self {
            unit: branch_list(unit),
            partition: branch_list(partition),
        })
    }

    /// The lists an earlier step of the scenario learned for `entity`.
    fn named_before<'a>(world: &'a ScenarioWorld, entity: &str) -> &'a Self {
        world
            .archived_branches
            .get(entity)
            .expect("an earlier step names the branches of this processor from a backup")
    }

    /// The checkpoints of `kind` that `branches` branches of the unit have.
    fn checkpoints(&self, kind: RuntimeStateKind, branches: usize) -> ExpectedBranchCheckpoints {
        ExpectedBranchCheckpoints {
            lifecycle: self.unit.placement.clone(),
            kind,
            branches,
        }
    }
}

async fn branch_replica_checkpoints(
    world: &mut ScenarioWorld,
    owner_kind: ModelKind,
    entity: String,
    replica: String,
    owner: String,
    unit: Option<Unit>,
    surviving: SurvivingBranchList,
) {
    let replica = expand_placeholders(world, &replica);
    let owner = expand_placeholders(world, &owner);
    let lifecycles = match owner_kind {
        // A backup that pauses the domain waits until the reorderer has released every row it holds.
        ModelKind::Reorderer => running_lifecycles(world, &owner, owner_kind, &entity).await,
        _ => archived_lifecycles(world, &owner, LifecycleCapture::Paused).await,
    };
    let archived = ArchivedBranches::of_both(&lifecycles, owner_kind, &entity, unit)
        .expect("the archive names both branches, in the lifetimes their partition lists");
    let list = &archived.partition;
    let cluster = world.cluster();
    cluster
        .wait_for_branch_replica_checkpoints(
            &owner,
            &replica,
            archived.checkpoints(branch_state_kind(owner_kind), 2),
        )
        .await
        .expect("both complete replica checkpoints cover the current branch publications");
    match surviving {
        SurvivingBranchList::Current => cluster
            .wait_for_surviving_branch_list(&owner, list)
            .await
            .expect("a promoted replica continues both branches, whose list it holds"),
        SurvivingBranchList::Older => {
            let held = cluster
                .held_branch_list_revision(&owner, list)
                .await
                .expect("every node answers which list of branches it holds")
                .expect("a replica keeps the list of branches it held before");
            assert!(
                held < list.revision,
                "the list held beside owner {owner} must be older than revision {}, found {held}",
                list.revision
            );
        }
    }
}

/// From now on every question `replica` asks about inferencer state another node owns reaches that
/// node `delay` late, as one does that waits for its turn on a busy node.
#[given(expr = "replica {string} asks for inferencer state {string} late")]
fn replica_asks_for_inferencer_state_late(
    world: &mut ScenarioWorld,
    replica: String,
    delay: String,
) {
    let replica = node_name(&expand_placeholders(world, &replica));
    let delay = parse_duration_text(&delay).assured("the scenario names a valid delay");
    world
        .fault_injection
        .delay_replica_questions(replica, RuntimeStateKind::Inferencer, delay);
}

/// From now on every fetch of a copy of inferencer state `replica` was told of reaches the owner
/// `delay` late, as one does that waits for memory for the copy's first chunk.
#[given(expr = "replica {string} fetches the inferencer state it was told of {string} late")]
fn replica_fetches_inferencer_state_late(
    world: &mut ScenarioWorld,
    replica: String,
    delay: String,
) {
    let replica = node_name(&expand_placeholders(world, &replica));
    let delay = parse_duration_text(&delay).assured("the scenario names a valid delay");
    world
        .fault_injection
        .delay_replica_fetches(replica, RuntimeStateKind::Inferencer, delay);
}

/// Follows what both replicas of a running inferencer store of its two branches until each took
/// `copies` newer copies of each branch, one after another.
///
/// The owner tells its replicas of what changed at most once every publication interval, so a
/// replica can take one newer copy of a branch in each. A bound well below two intervals for each
/// copy therefore fails when a replica gets a copy only in every second interval.
#[then(
    expr = "within {string} replicas {string} and {string} of owner {string} each take {int} \
            newer copies of both branches of inferencer {string}"
)]
async fn replicas_take_newer_inferencer_copies(
    world: &mut ScenarioWorld,
    within: String,
    first: String,
    second: String,
    owner: String,
    copies: usize,
    entity: String,
) {
    let within = parse_duration_text(&within).assured("the scenario names a valid bound");
    let owner = expand_placeholders(world, &owner);
    let replicas = [
        expand_placeholders(world, &first),
        expand_placeholders(world, &second),
    ];
    let lifecycles = running_lifecycles(world, &owner, ModelKind::Inferencer, &entity).await;
    let lifecycle = lifecycles
        .iter()
        .find(|lifecycle| {
            lifecycle.owner_kind == ModelKind::Inferencer && lifecycle.entity.as_str() == entity
        })
        .assured("the wait above ended on the inferencer's own lifecycle");
    world
        .cluster()
        .wait_for_newer_replica_copies(
            &owner,
            &replicas,
            ExpectedBranchCheckpoints {
                lifecycle: lifecycle_placement(lifecycle),
                kind: RuntimeStateKind::Inferencer,
                branches: 2,
            },
            copies,
            within,
        )
        .await
        .unwrap_or_else(|error| panic!("inferencer '{entity}' on {owner}: {error}"));
}

#[then(expr = "within {string} inferencer {string} has no retained branch for tenant {string}")]
async fn inferencer_branch_evicted(
    world: &mut ScenarioWorld,
    within: String,
    inferencer: String,
    tenant: String,
) {
    let bound = parse_duration_text(&within).expect("a valid condition bound");
    let deadline = Instant::now() + bound;
    loop {
        let leader = current_leader_node(world).await;
        let file = archive_path(
            world,
            &format!(
                "inferencer-eviction-{}.nvxb",
                crate::common::raw_session::fresh_execution_reference()
            ),
        );
        let command = format!("BACKUP DOMAIN {} TO '{}';", world.domain, file.display());
        world
            .cluster()
            .run_command(&leader, &world.domain, &command)
            .await
            .expect("the public client captures branch lifecycle metadata");
        let archive = described_archive(file).await;
        let retained = archive
            .domains
            .iter()
            .flat_map(|domain| &domain.state)
            .filter_map(|state| match state {
                DescribedRuntimeState::BranchLifecycle { lifecycle, .. }
                    if lifecycle.owner_kind == ModelKind::Inferencer
                        && lifecycle.entity.as_str() == inferencer =>
                {
                    Some(lifecycle)
                }
                _ => None,
            })
            .flat_map(|lifecycle| &lifecycle.branches)
            .any(|branch| {
                branch.key.fields().is_some_and(|key| {
                    key.iter().any(|field| {
                        field.name == "tenant"
                            && field.value == nervix_backup::StateValue::String(tenant.clone())
                    })
                })
            });
        if !retained {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "inference branch {tenant:?} remains in the public lifecycle archive after {within}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(25)).await;
    }
}
