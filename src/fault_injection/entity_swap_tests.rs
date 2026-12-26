//! Entity swap fault arming qualification.
//!
//! Layer: test harness, outside the product layer order.
//! Owns: which entities a scenario may arm a swap failure for, and that a swap leaves the pause
//! armed for its next step in place.
//! Depends on: the host's fault controls and vocabulary identities.
//! Must not know: the entity swap, schedules or the runtime.

use std::time::Duration;

use meticulous::ResultExt as _;
use nervix_models::{ClusterNodeName, DomainName, ModelKind, ModelName, NodeRef};
use nervix_primitives::time::timeout;

use super::FaultInjection;

fn node() -> ClusterNodeName {
    ClusterNodeName::parse("node-1").assured("the test node is a valid literal name")
}

fn domain() -> DomainName {
    DomainName::parse("swaps").assured("the test domain is a valid literal name")
}

fn entity(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::try_from(name).assured("the test entity is a valid literal name"),
    )
}

#[test]
fn a_swap_failure_armed_for_a_processor_fails_only_its_swap_until_cleared() {
    let faults = FaultInjection::default();
    let dedupe = entity(ModelKind::Deduplicator, "dedupe");
    faults.fail_entity_swaps_while_replacing_on(&node(), &domain(), dedupe.clone());
    assert!(faults.entity_swap_fails_while_replacing(&node(), &domain(), &dedupe));
    assert!(!faults.entity_swap_fails_while_replacing(
        &node(),
        &domain(),
        &entity(ModelKind::Reingestor, "dedupe")
    ));
    faults.clear_entity_swap_failures_on(&node(), &domain());
    assert!(!faults.entity_swap_fails_while_replacing(&node(), &domain(), &dedupe));
}

#[test]
#[should_panic(expected = "an ingestor's step of a committed change cannot fail")]
fn a_swap_failure_cannot_be_armed_for_an_ingestor() {
    FaultInjection::default().fail_entity_swaps_while_replacing_on(
        &node(),
        &domain(),
        entity(ModelKind::Ingestor, "events"),
    );
}

/// The scenario lets the swap go on from the first junction and at once arms the pause for the
/// second one, before the swap has moved.
#[nervix_primitives::test(start_paused = true)]
async fn a_swap_that_leaves_a_pause_stops_at_the_one_armed_since() {
    let faults = FaultInjection::default();
    let (first, second) = (
        entity(ModelKind::Junction, "first"),
        entity(ModelKind::Junction, "second"),
    );
    faults.pause_entity_swap_while_replacing_on(&node(), &domain(), first.clone());
    let (node, domain) = (node(), domain());
    let swap = async {
        for junction in [&first, &second] {
            nervix_primitives::task::consume_budget().await;
            faults
                .pause_entity_swap_while_replacing_if_armed(&node, &domain, junction)
                .await;
        }
    };
    let scenario = async {
        faults
            .wait_for_entity_swap_replacement_pause(&node, &domain)
            .await;
        faults.release_entity_swap_replacement_pause(&node, &domain);
        faults.pause_entity_swap_while_replacing_on(&node, &domain, second.clone());
        faults
            .wait_for_entity_swap_replacement_pause(&node, &domain)
            .await;
        faults.release_entity_swap_replacement_pause(&node, &domain);
    };
    timeout(
        Duration::from_secs(60),
        futures_util::future::join(swap, scenario),
    )
    .await
    .expect("the swap stops at both junctions");
}
