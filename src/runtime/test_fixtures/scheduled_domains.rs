//! The domains that tests schedule.
//!
//! Layer: test harness.
//! - **Owns.** A scheduled domain with the one parametrizer of the fixtures and the schema of its
//!   keys.
//! - **Depends on.** The runtime's other fixtures.
//! - **Must not know.** What a test does with a schedule.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// `domain` with `by_tenant`, a parametrizer of one partition which `owner` owns.
pub(in crate::runtime) fn scheduled_single_partition(
    domain: &DomainName,
    owner: &str,
) -> ScheduledDomain {
    let owner = named::<ClusterNodeName>(owner);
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
    let key = scheduled_model(nervix_models::Model::Schema(key));
    ScheduledDomain::new(domain.clone(), vec![key, parametrizer], Vec::new())
}
