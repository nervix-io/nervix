//! What the list a node knows says about a branch its unit restored.

use nervix_interconnect::BranchDecisionKind;

use super::*;
use crate::runtime::test_fixtures::{
    domain, install_test_domain_execution, named, string_branch_key, tenant_parametrizer_schedule,
};

/// A branch that drains is on its partition's list for as long as it still delivers something, so
/// what it continued with is its own to pass on. Only its removal ends it.
#[nervix_primitives::test]
async fn a_list_names_a_branch_until_its_partition_removes_it() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let parametrizer = named::<ParametrizerName>("test_branch");
    install_test_domain_execution(
        &runtime,
        &domain,
        tenant_parametrizer_schedule(),
        DomainRoutingSnapshot::default(),
    );
    let key = string_branch_key("tenant", "acme");
    let acme = key.clone().expect("one string field forms a branch key");
    let partition = runtime.install_test_branch_partition(
        &domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-1"),
        [(acme.clone(), 7)],
    );
    let lists = UnitBranchLists {
        runtime: &runtime,
        domain: &domain,
        parametrizer: &parametrizer,
        transition: None,
    };
    assert_eq!(lists.find(&key, 7), ListedLifetime::Named);
    assert_eq!(
        lists.find(&key, 6),
        ListedLifetime::Unnamed,
        "the key's earlier branch is over"
    );

    partition.publish(2, [(acme.clone(), 7, BranchDecisionKind::Drain)]);
    assert_eq!(lists.find(&key, 7), ListedLifetime::Named);

    partition.publish(3, [(acme, 7, BranchDecisionKind::Remove)]);
    assert_eq!(lists.find(&key, 7), ListedLifetime::Unnamed);
}
