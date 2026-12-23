//! The pass of an entity swap through its holds and its stops, at its owner.
//!
//! Layer: test harness.
//! - **Owns.** Tests that the pass holds relays together for as long as nothing ends on this node
//!   between them, and one after the other where something does.
//! - **Depends on.** The production pass, the order the registry decides for it and the runtime's
//!   test fixtures.
//! - **Must not know.** Control-plane orchestration, or what the swap replaces after the pass.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::ScheduledDomain;

use super::*;

fn cluster_node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test node is an identifier-shaped literal")
}

/// The relays `incoming`, `between` and `outgoing`, which node-1 owns, and the junctions `first`
/// and `second`, which carry rows from each of them to the next and run on `runs_on`.
fn two_junctions_in_a_row(domain: &DomainName, runs_on: &ClusterNodeName) -> ScheduledDomain {
    let mut nodes = test_event_relays(&["incoming", "between", "outgoing"]);
    for junction in [
        test_junction("first", "incoming", "between"),
        test_junction("second", "between", "outgoing"),
    ] {
        nodes.push(junction.placed_on(Some(runs_on.clone()), vec![runs_on.clone()]));
    }
    ScheduledDomain::new(domain.clone(), nodes, Vec::new())
}

/// What the pass of one swap did on node-1.
#[derive(Debug, PartialEq, Eq)]
struct Pass {
    junctions_before: usize,
    junctions_after: usize,
    /// How many relays each hold took, in the order the pass engaged the holds.
    held_together: Vec<usize>,
}

fn junctions_running_here(runtime: &Runtime, domain: &DomainName) -> usize {
    runtime
        .inner
        .executions
        .get(domain)
        .assured("the test domain keeps its execution installed")
        .node_tasks
        .len()
}

/// Runs, on node-1, the pass of a swap that replaces both junctions and holds all three relays,
/// while the junctions run on `runs_on`.
async fn pass_over_junctions_on(runs_on: &str) -> Pass {
    let local_node = cluster_node("node-1");
    let domain = domain("default");
    let scheduled = two_junctions_in_a_row(&domain, &cluster_node(runs_on));
    let runtime = Runtime::default();
    attach_loopback_cluster(&runtime, &local_node).await;
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    runtime
        .rebuild_domain_from_schedule(&local_node, &domain, Some(scheduled.clone()), true)
        .await
        .assured("the fixture builds a running domain");

    let revision = ExecutionRevision::from_scheduled(&scheduled)
        .assured("the fixture schedules a complete revision");
    let entities = SortedSet::from_unsorted(vec![
        NodeRef::new(ModelKind::Junction, named::<ModelName>("first")),
        NodeRef::new(ModelKind::Junction, named::<ModelName>("second")),
    ])
    .into_vec();
    let relays = BTreeSet::from(["incoming", "between", "outgoing"].map(named::<RelayName>));
    let held = relays.iter().cloned().collect::<Vec<_>>();
    let change = EntitySwapExecution {
        stop_order: SwapStopOrder::plan(&scheduled.schedule, &entities, &held),
        entities: entities.clone(),
        reassignments: Vec::new(),
        dynamic_updates: Vec::new(),
        state_purges: BTreeMap::new(),
        gate_relays: Vec::new(),
        forced_recovery_relays: Vec::new(),
    };
    let explicitly_replaced = entities.iter().cloned().collect::<BTreeSet<_>>();
    let targets = EntityGateTargets::Entities(entities.clone());
    let forced_recovery = ForcedRecoveryRoutes::of(&change, &revision, Some(&local_node));

    let junctions_before = junctions_running_here(&runtime, &domain);
    let mut holds = Vec::new();
    let mut journal = EntitySwapJournal::new(None);
    runtime
        .hold_and_stop_upstream_first(
            &domain,
            &revision,
            SwapStops {
                change: &change,
                entities: &entities,
                explicitly_replaced: &explicitly_replaced,
                reassignments: &[],
                relays: &relays,
                forced_recovery: &forced_recovery,
                targets: &targets,
                local_node_id: Some(&local_node),
            },
            &mut holds,
            &mut journal,
        )
        .await
        .expect("nothing fails the pass");
    let mut held_together = Vec::with_capacity(holds.len());
    for hold in &holds {
        held_together.push(hold.gates.len());
    }
    Pass {
        junctions_before,
        junctions_after: junctions_running_here(&runtime, &domain),
        held_together,
    }
}

#[nervix_primitives::test]
async fn a_pass_in_which_nothing_ends_here_holds_every_relay_at_once() {
    assert_eq!(
        pass_over_junctions_on("node-2").await,
        Pass {
            junctions_before: 0,
            junctions_after: 0,
            held_together: vec![3],
        }
    );
}

#[nervix_primitives::test]
async fn a_pass_that_ends_two_junctions_in_a_row_holds_their_relays_one_after_the_other() {
    assert_eq!(
        pass_over_junctions_on("node-1").await,
        Pass {
            junctions_before: 2,
            junctions_after: 0,
            held_together: vec![1, 1, 1],
        }
    );
}
