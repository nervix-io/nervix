//! Layer: test harness.
//! Owns: the steps that wait until a server that became a replica holds what the owner of a
//! processor or of a relay has.
//! Depends on: the identities and revisions a backup names, and the cluster's snapshot probe.
//! Must not know: runtime placement maps or native checkpoint encoding.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// Waits until `replica` holds the list of branches its owner tells of, a copy of both branches in
/// it, and until the partition's own list, which a promoted replica follows, would survive too.
///
/// The backup only names the branches, so the scenario takes it before whatever it does to the
/// owner. A backup taken later would have the owner hand out its list, which is what this checks.
#[then(
    expr = "replica {string} of owner {string} eventually holds the list of branches of {word} \
            {string} and a copy of both branches that backup {string} names"
)]
async fn replica_holds_both_branches(
    world: &mut ScenarioWorld,
    replica: String,
    owner: String,
    kind: String,
    entity: String,
    file: String,
) {
    let replica = expand_placeholders(world, &replica);
    let owner = expand_placeholders(world, &owner);
    let owner_kind = kind
        .parse::<ModelKind>()
        .assured("the step names a kind of processor as the cluster status does");
    let file = archive_path(world, &file);
    let lifecycles = lifecycles_of(archived_domain(world, file).await);
    let archived = ArchivedBranches::of_both(&lifecycles, owner_kind, &entity, None)
        .expect("the archive names both branches, in the lifetimes their partition lists");
    let cluster = world.cluster();
    cluster
        .wait_for_branches_on_replica(
            &owner,
            &replica,
            archived.unit.placement,
            branch_state_kind(owner_kind),
        )
        .await
        .expect("the replica takes its owner's list of branches and a copy of each branch in it");
    cluster
        .wait_for_surviving_branch_list(&owner, &archived.partition)
        .await
        .expect("another node holds the partition's list, which names both branches");
}

/// Waits until `replica` holds every row `relay` has now, by the revision a backup taken now names.
///
/// The backup reads the rows and saves none of them, so the replica gets them as it always does.
#[then(expr = "replica {string} eventually holds every row relay {string} has now")]
async fn replica_holds_the_relays_rows(world: &mut ScenarioWorld, replica: String, relay: String) {
    let replica = expand_placeholders(world, &replica);
    let file = domain_backup(world, &replica, LifecycleCapture::Paused).await;
    let domain = archived_domain(world, file).await;
    let start_version = domain.record.start_version;
    let mut rows = None;
    for state in domain.state {
        if let DescribedRuntimeState::Materialized { descriptor, .. } = state
            && descriptor.entity.as_str() == relay
        {
            rows = Some(descriptor);
        }
    }
    let rows = rows.expect("the backup holds the rows of the relay");
    let placement = StatePlacementEnvelope {
        domain: rows.domain,
        state: RuntimeState::MaterializedRelay {
            schema: rows.schema.materialized_at(start_version),
        },
        kind: ModelKind::Relay,
        identifier: rows.entity,
        unit: rows.unit,
        branch_key: BranchKeyFields::Unparametrized,
    };
    world
        .cluster()
        .wait_for_revision_on_replica(&replica, &placement, rows.revision)
        .await
        .expect("the replica takes the rows the backup names");
}
