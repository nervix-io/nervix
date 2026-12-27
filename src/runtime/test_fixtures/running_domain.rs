//! A node that runs a whole domain, and the change of that domain in place.
//!
//! Layer: test harness.
//! - **Owns.** Building a running domain from a schedule, applying the next schedule to it the way
//!   a node does, how its parts are parametrized by the fixtures' one parametrizer, and a window
//!   that runs once for each of its keys.
//! - **Depends on.** The production rebuild and swap, and the runtime's other fixtures.
//! - **Must not know.** What a test expects of the change.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::{scheduled_domains::tenant_key_schema, *};
use crate::registry::ExecutionDelta;

/// The runtime of the node `name`, attached to a cluster of its own, which runs `scheduled` as the
/// unpaced `domain`.
pub(in crate::runtime) async fn node_running(
    name: &str,
    domain: &DomainName,
    scheduled: ScheduledDomain,
) -> Runtime {
    node_running_on(Runtime::default(), name, domain, scheduled).await
}

/// [`node_running`] over `runtime`, which holds the resources `scheduled` binds.
pub(in crate::runtime) async fn node_running_on(
    runtime: Runtime,
    name: &str,
    domain: &DomainName,
    scheduled: ScheduledDomain,
) -> Runtime {
    let node = named::<ClusterNodeName>(name);
    let interconnect = crate::application::test_fixtures::test_interconnect("test", &node).await;
    node_running_over(runtime, interconnect, domain, scheduled).await
}

/// [`node_running_on`] over `interconnect`, a transport bound under the node's name whose test
/// keeps what it receives.
pub(in crate::runtime) async fn node_running_over(
    runtime: Runtime,
    interconnect: Transport,
    domain: &DomainName,
    scheduled: ScheduledDomain,
) -> Runtime {
    let node = interconnect.node_id().clone();
    attach_loopback_cluster_over(&runtime, &node, interconnect).await;
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    runtime
        .rebuild_domain_from_schedule(&node, domain, Some(scheduled), true)
        .await
        .assured("the fixture builds a running domain");
    runtime
}

/// The boundary services of `relay` in the running `domain`.
pub(in crate::runtime) fn relay_services(
    runtime: &Runtime,
    domain: &DomainName,
    relay: &str,
) -> Arc<RelayBoundaryServices> {
    let execution = runtime
        .inner
        .executions
        .get(domain)
        .assured("the test domain keeps its execution installed");
    execution
        .relay_services
        .get(&named::<RelayName>(relay))
        .assured("the fixture declares the relay")
        .clone()
}

/// Makes `desired` of the running `domain` in place, as a node does with the next committed
/// schedule after `installed`.
///
/// The future of a swap is large in a debug build, and the thread of a test has a small stack, so
/// it lives on the heap.
pub(in crate::runtime) async fn swap_running_domain(
    runtime: &Runtime,
    domain: &DomainName,
    installed: &ScheduledDomain,
    desired: &ScheduledDomain,
) -> error_stack::Result<(), RuntimeError> {
    let ExecutionDelta::EntitySwap(swap) = ExecutionDelta::between(Some(installed), Some(desired))
    else {
        panic!("the change swaps parts of the running domain");
    };
    let revision = ExecutionRevision::from_scheduled(desired)
        .assured("the fixture schedules a complete revision");
    let local_node = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("the fixture attaches the node to a cluster")
        .local_node_id()
        .clone();
    // As a node's pass does, before it changes anything else of the domain.
    runtime
        .install_moved_partitions(&revision, &local_node)
        .await?;
    Box::pin(runtime.swap_scheduled_nodes(domain, revision, &swap)).await
}

/// How a relay or processor that runs once for each tenant is parametrized, by the one partition
/// of `by_tenant`.
pub(in crate::runtime) fn resolved_by_tenant() -> ResolvedParametrization {
    ResolvedParametrization::parametrized(
        named("by_tenant"),
        tenant_key_schema(),
        nervix_models::ResolvedParametrizerPartitions::ONE,
    )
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
