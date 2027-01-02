//! The nodes of the domains that tests schedule.
//!
//! Layer: test harness.
//! - **Owns.** The nodes of a schedule that statements describe, the one parametrizer of the
//!   fixtures with the schema of its keys, a window that runs once for each of these keys, and a
//!   domain in which that parametrizer's partition count changes.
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
    let key = tenant_key_schema();
    let parametrizer = scheduled_model(nervix_models::Model::Parametrizer(CreateParametrizer {
        labels: Default::default(),
        name: named("by_tenant"),
        schema: key.name.clone(),
        ttl: "1h".to_string(),
        partitions: nervix_models::ParametrizerPartitions::ONE,
        max_branches: nonzero_ext::nonzero!(64u64),
    }))
    .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
        named("by_tenant"),
        key.clone(),
        nervix_models::ResolvedParametrizerPartitions::ONE,
    )))
    .placed_on(Some(owner.clone()), vec![owner]);
    vec![
        scheduled_model(nervix_models::Model::Schema(key)),
        parametrizer,
    ]
}

/// `domain` while the partition count of its parametrizer `by_tenant` changes as `epoch` says.
/// `owner` owns every partition of the parametrizer. Every unit of `followers`, whose branches
/// `by_tenant` divides, runs on node-1. As in every schedule, only a node that keeps state for each
/// key goes on with the units the new count lacks.
pub(in crate::runtime) fn scheduled_repartitioning(
    domain: &DomainName,
    epoch: &nervix_models::ParametrizerPartitionEpoch,
    owner: &str,
    followers: impl IntoIterator<Item = nervix_models::Model>,
) -> ScheduledDomain {
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let key = tenant_key_schema();
    let declared = match epoch.partitions {
        nervix_models::ResolvedParametrizerPartitions::Direct(count) => {
            nervix_models::ParametrizerPartitions::Direct(count)
        }
        nervix_models::ResolvedParametrizerPartitions::Inherited(_) => {
            nervix_models::ParametrizerPartitions::Inherited
        }
    };
    let divided = |model: nervix_models::Model, node: &str| {
        let mut units = epoch.partitions.units();
        if model.keeps_state_per_key() {
            units.extend(epoch.holding_units());
        }
        NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]))
            .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
                parametrizer.clone(),
                key.clone(),
                epoch.partitions,
            )))
            .with_units(&units)
            .placed_on(Some(named(node)), vec![named(node)])
    };
    let mut nodes = test_event_relays(&[]);
    nodes.push(scheduled_model(nervix_models::Model::Schema(key.clone())));
    nodes.push(divided(
        nervix_models::Model::Parametrizer(CreateParametrizer {
            labels: Default::default(),
            name: parametrizer.clone(),
            schema: key.name.clone(),
            ttl: "5m".to_string(),
            partitions: declared,
            max_branches: nonzero_ext::nonzero!(1024u64),
        }),
        owner,
    ));
    for follower in followers {
        nodes.push(divided(follower, "node-1"));
    }
    ScheduledDomain::new(domain.clone(), nodes, Vec::new())
        .with_partition_epochs(BTreeMap::from([(parametrizer, epoch.clone())]))
}

/// The window `counts`, once for each tenant. It reads `incoming`, and waits for more rows than any
/// test sends before it writes into `totals`.
pub(in crate::runtime) fn tenant_window() -> nervix_models::Model {
    let window = scheduled_statement(
        "CREATE WINDOW PROCESSOR counts FROM incoming ATTACHED WIDTH 100 MESSAGES STEP 100 \
         MESSAGES MAX STATE SIZE 1MiB UNPARAMETRIZED TO totals SET seq = COUNT(input.seq)",
    );
    let mut window = *window.node.config;
    let nervix_models::Model::WindowProcessor(declared) = &mut window else {
        panic!("the statement creates a window processor");
    };
    declared.parametrized_by =
        nervix_models::NodeParametrization::parametrized_by(named("by_tenant"));
    window
}
