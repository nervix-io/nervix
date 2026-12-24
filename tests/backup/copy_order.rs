//! Steps that order the copies two owners make of their state for one backup cut.
//!
//! Layer: test harness.
//! - **Owns.** Holding one node before its copy, watching for the end of another node's copy, and
//!   letting a held copy begin.
//! - **Depends on.** The scenario's fault injector and its node names.
//! - **Must not know.** What a copy holds, or how a cut asks its owners for one.

use cucumber::{given, then, when};
use nervix_models::ClusterNodeName;

use super::*;

/// How long a copy may take to be reached or to end once its backup began. The backup takes its
/// lease, pauses its domain and drains it before any owner copies, and a loaded runner delays each;
/// the wait ends as soon as the copy is there.
const COPY_BUDGET: Duration = Duration::from_secs(120);

fn copying_node(world: &ScenarioWorld, node: &str) -> ClusterNodeName {
    crate::common::cluster::node_name(&expand_placeholders(world, node))
}

/// Every copy the node makes for a backup of the domain waits before it begins, until the scenario
/// lets it begin.
#[given(expr = "node {string} will wait before its copy for a backup of domain {string}")]
fn given_node_waits_before_its_copy(world: &mut ScenarioWorld, node: String, domain: String) {
    let owner = copying_node(world, &node);
    let domain = scenario_domain(world, &domain);
    world.fault_injection.hold_backup_copy(domain, owner);
}

/// The end of the node's next copy for a backup of the domain can be waited for. The copy itself is
/// held up nowhere.
#[given(expr = "node {string} is watched for its copy for a backup of domain {string}")]
fn given_node_is_watched_for_its_copy(world: &mut ScenarioWorld, node: String, domain: String) {
    let owner = copying_node(world, &node);
    let domain = scenario_domain(world, &domain);
    world.fault_injection.watch_backup_copy(domain, owner);
}

#[then(expr = "node {string} waits before its copy for the backup of domain {string}")]
async fn then_node_waits_before_its_copy(world: &mut ScenarioWorld, node: String, domain: String) {
    let owner = copying_node(world, &node);
    let domain = scenario_domain(world, &domain);
    let held = world
        .fault_injection
        .wait_for_held_backup_copy(&domain, &owner);
    nervix_primitives::time::timeout(COPY_BUDGET, held)
        .await
        .unwrap_or_else(|_| panic!("node {owner} never came to its copy of domain {domain}"));
}

#[then(expr = "node {string} has made its copy for the backup of domain {string}")]
async fn then_node_has_made_its_copy(world: &mut ScenarioWorld, node: String, domain: String) {
    let owner = copying_node(world, &node);
    let domain = scenario_domain(world, &domain);
    let copied = world.fault_injection.wait_for_backup_copy(&domain, &owner);
    nervix_primitives::time::timeout(COPY_BUDGET, copied)
        .await
        .unwrap_or_else(|_| panic!("node {owner} never ended its copy of domain {domain}"));
}

#[when(expr = "node {string} begins its copy for the backup of domain {string}")]
fn when_node_begins_its_copy(world: &mut ScenarioWorld, node: String, domain: String) {
    let owner = copying_node(world, &node);
    let domain = scenario_domain(world, &domain);
    world.fault_injection.release_backup_copy(&domain, &owner);
}
