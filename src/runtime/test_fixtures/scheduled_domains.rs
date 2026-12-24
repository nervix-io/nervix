//! The nodes of the domains that tests schedule.
//!
//! Layer: test harness.
//! - **Owns.** The nodes of a schedule that statements describe, and the one parametrizer of the
//!   fixtures with the schema of its keys.
//! - **Depends on.** The language's statement parser and the runtime's other fixtures.
//! - **Must not know.** What a test does with a schedule.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// The graph nodes that `statements` create, in written order, each scheduled as
/// [`scheduled_statement`] schedules it.
pub(in crate::runtime) fn scheduled_statements(statements: &[&str]) -> Vec<NodeSchedule> {
    let mut nodes = Vec::with_capacity(statements.len());
    for statement in statements {
        nodes.push(scheduled_statement(statement));
    }
    nodes
}

/// The schema of the keys of `by_tenant`: the name of a tenant.
pub(super) fn tenant_key_schema() -> CreateSchema {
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

/// `domain` with `by_tenant`, a parametrizer of one partition which `owner` owns.
pub(in crate::runtime) fn scheduled_single_partition(
    domain: &DomainName,
    owner: &str,
) -> ScheduledDomain {
    ScheduledDomain::new(domain.clone(), single_partition_nodes(owner), Vec::new())
}

/// The nodes of `by_tenant`, a parametrizer of one partition which `owner` owns: the schema of its
/// keys and the parametrizer itself.
pub(in crate::runtime) fn single_partition_nodes(owner: &str) -> Vec<NodeSchedule> {
    let owner = named::<ClusterNodeName>(owner);
    let key_schema = scheduled_model(nervix_models::Model::Schema(tenant_key_schema()));
    let parametrizer = scheduled_model(nervix_models::Model::Parametrizer(CreateParametrizer {
        labels: Default::default(),
        name: named("by_tenant"),
        schema: named("tenant_key"),
        ttl: "1h".to_string(),
        partitions: nervix_models::ParametrizerPartitions::ONE,
        max_branches: nonzero_ext::nonzero!(64u64),
    }))
    .placed_on(Some(owner.clone()), vec![owner]);
    vec![key_schema, parametrizer]
}
