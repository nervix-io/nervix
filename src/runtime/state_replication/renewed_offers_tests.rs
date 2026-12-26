//! Layer: test harness.
//! Owns: the order in which a pass over this node's states makes the offers it renews.
//! May depend on: the production routes and passes, and replicated states that hold nothing.
//! Must not know: the transport, what a replica answers or control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{SchemaFingerprint, Unit};
use nervix_primitives::publication::ArcSwapOption;

use super::*;
use crate::runtime::{
    ReplicatedBranchAggregatedState, ReplicatedMaterializedRelayState, RuntimeMetrics,
    state_assignment::SharedStateAssignment,
    test_fixtures::{domain, named, string_branch_key},
};

/// Eight tenants: a hash order of their branches matches the order of their keys only by a
/// one-in-40,320 accident.
const TENANTS: [&str; 8] = [
    "acme", "beta", "coral", "delta", "ember", "fjord", "grove", "harbor",
];

/// The placement of a state that the unit of `relay` keeps.
fn placement(
    relay: &str,
    state: RuntimeState,
    branch_key: Option<BranchKey>,
) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("shop"),
        state,
        kind: ModelKind::Relay,
        identifier: named(relay),
        unit: Unit::SINGLE,
        branch_key,
    }
}

/// Two relays keep their metrics and the rows of nine branches each, and two replicas copy them.
/// A pass meets those states in the order of a hash map. The offers go out unit by unit, and in
/// each by kind of state, branch and replica.
#[nervix_primitives::test]
async fn a_pass_makes_its_offers_in_the_order_of_what_they_name() {
    let replicas = ["node-2", "node-3"].map(named::<ClusterNodeName>);
    let rows = RuntimeState::MaterializedRelay {
        schema: SchemaFingerprint::from_digest([1; 32]),
    };
    let assignment: SharedStateAssignment = Arc::new(ArcSwapOption::empty());
    let routes = routing::StateReplicationRouting::default();
    let mut in_order = Vec::new();
    for relay in ["latest_orders", "latest_payments"] {
        let aggregated = placement(relay, RuntimeState::BranchAggregated, None);
        let metrics = ReplicatedBranchAggregatedState::new(
            aggregated.clone(),
            None,
            &RuntimeMetrics::default(),
            None,
        )
        .assured("a state without a checkpoint has nothing to decode");
        routes.install(
            aggregated.clone(),
            assignment.clone(),
            ReplicatedState::BranchAggregated(Arc::new(metrics)),
        );
        in_order.push(aggregated);

        let mut branches = vec![None];
        branches.extend(TENANTS.map(|tenant| string_branch_key("tenant", tenant)));
        for branch in branches {
            let placement = placement(relay, rows, branch);
            let state = ReplicatedMaterializedRelayState::new(
                1,
                placement.clone(),
                StdArc::new(arrow_schema::Schema::empty()),
            );
            routes.install(
                placement.clone(),
                assignment.clone(),
                ReplicatedState::MaterializedRelay(Arc::new(state)),
            );
            in_order.push(placement);
        }
    }

    let mut renewed = RenewedOffers::default();
    routes
        .visit_every_route(|route| {
            for replica in replicas.iter().rev() {
                renewed.note(route, replica);
            }
        })
        .await;

    let mut made = Vec::new();
    for offer in renewed.in_order() {
        made.push((offer.route.placement().clone(), offer.replica));
    }
    let mut expected = Vec::new();
    for placement in in_order {
        for replica in &replicas {
            expected.push((placement.clone(), replica.clone()));
        }
    }
    assert_eq!(made, expected);
}
