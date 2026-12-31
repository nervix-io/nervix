//! Schedule decision tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests for drain, relocation, failover, quorum and schedule-merge decisions.
//! - **Depends on.** The application scheduling decisions and the shared application test fixtures.
//! - **Must not know.** Runtime execution, consensus storage or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_models::{
    ClusterNodeName, ClusterSchedule, DomainName, Model, ModelKind, NodeSchedule, ScheduledDomain,
    WasmStateGenerations,
};
use nonzero_ext::nonzero;

use super::super::{
    ownership_handoff::{DrainMove, prefer_former_owners_as_replicas},
    session_service::SessionServiceImpl,
    test_fixtures::{
        named, node_named, placement, placement_group, placement_member, scheduled_node,
        scheduled_node_on, single_unit,
    },
};

/// The node the domain's first hard group runs on.
fn group_host(scheduled: &ScheduledDomain) -> Option<&ClusterNodeName> {
    scheduled
        .placement
        .group_primary(&scheduled.schedule.placement_groups[0])
}

#[test]
fn drop_node_quorum_error_allows_available_current_quorum() {
    let voters = BTreeSet::from([
        named::<ClusterNodeName>("node-1"),
        named::<ClusterNodeName>("node-2"),
        named::<ClusterNodeName>("node-3"),
    ]);
    let live_node_ids = BTreeSet::from([
        named::<ClusterNodeName>("node-1"),
        named::<ClusterNodeName>("node-3"),
    ]);

    assert!(
        SessionServiceImpl::drop_node_quorum_error(
            &ClusterNodeName::parse("node-2").expect("valid name"),
            &voters,
            &live_node_ids
        )
        .is_none()
    );
}

#[test]
fn drop_node_rebuild_uses_only_schedulable_nodes_for_new_assignments() {
    let live_voters = vec![
        named::<ClusterNodeName>("node-live"),
        named::<ClusterNodeName>("node-cordoned"),
    ];
    let schedulable_nodes = vec![named::<ClusterNodeName>("node-live")];

    let (new_assignment_candidates, preservable_nodes) =
        SessionServiceImpl::drop_node_schedule_node_sets(&live_voters, &schedulable_nodes);

    assert_eq!(new_assignment_candidates, schedulable_nodes);
    assert_eq!(preservable_nodes, live_voters);
}

#[test]
fn move_next_scheduled_node_for_drain_moves_only_one_node_in_canonical_order() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node_on("ingest_notifications", ModelKind::Ingestor, "node-2"),
            scheduled_node_on("emit_notifications", ModelKind::Emitter, "node-2"),
        ],
        Vec::new(),
    );
    let desired = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node_on("ingest_notifications", ModelKind::Ingestor, "node-1"),
            scheduled_node_on("emit_notifications", ModelKind::Emitter, "node-3"),
        ],
        Vec::new(),
    );

    let moved = SessionServiceImpl::move_next_scheduled_node_for_drain(
        &mut schedule,
        &desired,
        &ClusterNodeName::parse("node-2").expect("valid name"),
        &BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
            named::<ClusterNodeName>("node-3"),
        ]),
        &super::UnitTargets::unconstrained(BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-3"),
        ])),
    );

    assert_eq!(
        moved,
        Some(DrainMove {
            label: "emitter emit_notifications".to_string(),
            promoted_replica: None,
            fallback_node: Some(ClusterNodeName::parse("node-3").expect("valid name")),
        })
    );
    assert_eq!(
        single_unit(&schedule, 0).assigned_nodes,
        vec![named::<ClusterNodeName>("node-2")]
    );
    assert_eq!(
        single_unit(&schedule, 1).assigned_nodes,
        vec![named::<ClusterNodeName>("node-3")]
    );
}

#[test]
fn planned_drain_uses_canonical_runtime_node_order() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node_on("zeta", ModelKind::Junction, "node-2"),
            scheduled_node_on("alpha", ModelKind::Junction, "node-2"),
        ],
        Vec::new(),
    );
    let desired = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node_on("zeta", ModelKind::Junction, "node-1"),
            scheduled_node_on("alpha", ModelKind::Junction, "node-1"),
        ],
        Vec::new(),
    );

    let moved = SessionServiceImpl::move_next_scheduled_node_for_drain(
        &mut schedule,
        &desired,
        &ClusterNodeName::parse("node-2").expect("valid name"),
        &BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
        ]),
        &super::UnitTargets::unconstrained(BTreeSet::from([named::<ClusterNodeName>("node-1")])),
    );

    assert_eq!(
        moved,
        Some(DrainMove {
            label: "junction alpha".to_string(),
            promoted_replica: None,
            fallback_node: Some(named::<ClusterNodeName>("node-1")),
        })
    );
    assert_eq!(
        single_unit(&schedule, 0).primary_node.as_ref(),
        Some(&named::<ClusterNodeName>("node-2"))
    );
    assert_eq!(
        single_unit(&schedule, 1).primary_node.as_ref(),
        Some(&named::<ClusterNodeName>("node-1"))
    );
}

#[test]
fn planned_drain_uses_the_first_member_to_order_placement_groups() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let alpha_members = vec![placement_member("alpha", ModelKind::Junction)];
    let zeta_members = vec![placement_member("zeta", ModelKind::Junction)];
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node_on("zeta", ModelKind::Junction, "node-2"),
            scheduled_node_on("alpha", ModelKind::Junction, "node-2"),
        ],
        vec![
            placement_group(zeta_members.clone()),
            placement_group(alpha_members.clone()),
        ],
    );
    let desired = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node_on("zeta", ModelKind::Junction, "node-1"),
            scheduled_node_on("alpha", ModelKind::Junction, "node-1"),
        ],
        vec![
            placement_group(zeta_members),
            placement_group(alpha_members),
        ],
    );

    let moved = SessionServiceImpl::move_next_scheduled_node_for_drain(
        &mut schedule,
        &desired,
        &ClusterNodeName::parse("node-2").expect("valid name"),
        &BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
        ]),
        &super::UnitTargets::unconstrained(BTreeSet::from([named::<ClusterNodeName>("node-1")])),
    );

    assert_eq!(
        moved,
        Some(DrainMove {
            label: "placement group [alpha]".to_string(),
            promoted_replica: None,
            fallback_node: Some(ClusterNodeName::parse("node-1").expect("valid name")),
        })
    );
    assert_eq!(
        single_unit(&schedule, 0).primary_node.as_ref(),
        Some(&named::<ClusterNodeName>("node-2"))
    );
    assert_eq!(
        single_unit(&schedule, 1).primary_node.as_ref(),
        Some(&named::<ClusterNodeName>("node-1"))
    );
}

#[test]
fn planned_drain_prefers_policy_target_and_retains_former_owner_as_first_replica() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("dedup_notifications", ModelKind::Deduplicator).placed_on(
                Some(node_named("node-2")),
                vec![
                    node_named("node-2"),
                    node_named("node-3"),
                    node_named("node-4"),
                ],
            ),
        ],
        Vec::new(),
    );
    let desired = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node("dedup_notifications", ModelKind::Deduplicator).placed_on(
                Some(node_named("node-1")),
                vec![node_named("node-1"), node_named("node-3")],
            ),
        ],
        Vec::new(),
    );

    let moved = SessionServiceImpl::move_next_scheduled_node_for_drain(
        &mut schedule,
        &desired,
        &ClusterNodeName::parse("node-2").expect("valid name"),
        &BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
            named::<ClusterNodeName>("node-3"),
        ]),
        &super::UnitTargets::unconstrained(BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-3"),
        ])),
    );

    assert_eq!(
        moved,
        Some(DrainMove {
            label: "deduplicator dedup_notifications".to_string(),
            promoted_replica: None,
            fallback_node: Some(ClusterNodeName::parse("node-1").expect("valid name")),
        })
    );
    assert_eq!(
        single_unit(&schedule, 0).primary_node.as_ref(),
        Some(&named::<ClusterNodeName>("node-1"))
    );
    assert_eq!(
        single_unit(&schedule, 0).assigned_nodes,
        vec![
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
            named::<ClusterNodeName>("node-3"),
        ]
    );
}

#[test]
fn drain_require_group_prefers_policy_target_over_common_replica() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let members = vec![
        placement_member("corridor_source", ModelKind::Junction),
        placement_member("corridor_emitter", ModelKind::Junction),
    ];
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("corridor_source", ModelKind::Junction).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
            scheduled_node("corridor_emitter", ModelKind::Junction).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
        ],
        vec![placement_group(members.clone())],
    );
    let desired = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node("corridor_source", ModelKind::Junction).placed_on(
                Some(node_named("node-1")),
                vec![node_named("node-1"), node_named("node-3")],
            ),
            scheduled_node("corridor_emitter", ModelKind::Junction).placed_on(
                Some(node_named("node-1")),
                vec![node_named("node-1"), node_named("node-3")],
            ),
        ],
        vec![placement_group(members)],
    );

    let moved = SessionServiceImpl::move_next_scheduled_node_for_drain(
        &mut schedule,
        &desired,
        &ClusterNodeName::parse("node-2").expect("valid name"),
        &BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
            named::<ClusterNodeName>("node-3"),
        ]),
        &super::UnitTargets::unconstrained(BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-3"),
        ])),
    );

    assert_eq!(
        moved,
        Some(DrainMove {
            label: "placement group [corridor_source, corridor_emitter]".to_string(),
            promoted_replica: None,
            fallback_node: Some(ClusterNodeName::parse("node-1").expect("valid name")),
        })
    );
    assert!(
        schedule
            .placement
            .nodes()
            .all(|(_, node)| node.single_unit().primary_node.as_ref()
                == Some(&ClusterNodeName::parse("node-1").expect("valid name")))
    );
    assert_eq!(
        group_host(&schedule),
        Some(&named::<ClusterNodeName>("node-1"))
    );
    assert!(schedule.placement.nodes().all(|(_, node)| {
        node.single_unit().assigned_nodes
            == vec![
                named::<ClusterNodeName>("node-1"),
                named::<ClusterNodeName>("node-2"),
            ]
    }));
}

/// What the first `steps` steps of draining `node-2` move, in order, while `node-1` and `node-3` can
/// take its work. A drain repeats such a step until one finds nothing to move, so a step beyond the
/// expected moves shows whether the drain ends.
fn first_moves_off_node_2(
    schedule: &mut ScheduledDomain,
    desired: &ScheduledDomain,
    steps: usize,
) -> Vec<String> {
    let live_nodes = BTreeSet::from([
        node_named("node-1"),
        node_named("node-2"),
        node_named("node-3"),
    ]);
    let targets = super::UnitTargets::unconstrained(BTreeSet::from([
        node_named("node-1"),
        node_named("node-3"),
    ]));
    let mut moved = Vec::new();
    for _ in 0..steps {
        let step = SessionServiceImpl::move_next_scheduled_node_for_drain(
            schedule,
            desired,
            &node_named("node-2"),
            &live_nodes,
            &targets,
        );
        if let Some(drain_move) = step {
            moved.push(drain_move.label);
        }
    }
    moved
}

#[test]
fn drain_moves_a_replicated_require_group_once_and_goes_on_to_the_next_unit() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let members = vec![
        placement_member("corridor_source", ModelKind::Junction),
        placement_member("corridor_emitter", ModelKind::Junction),
    ];
    let replicated_junction = |name: &str, primary: &str| {
        scheduled_node(name, ModelKind::Junction).placed_on(
            Some(node_named(primary)),
            vec![node_named(primary), node_named("node-3")],
        )
    };
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            replicated_junction("corridor_source", "node-2"),
            replicated_junction("corridor_emitter", "node-2"),
            replicated_junction("side_route", "node-2"),
        ],
        vec![placement_group(members.clone())],
    );
    let desired = ScheduledDomain::new(
        domain,
        vec![
            replicated_junction("corridor_source", "node-1"),
            replicated_junction("corridor_emitter", "node-1"),
            replicated_junction("side_route", "node-1"),
        ],
        vec![placement_group(members)],
    );

    let moved = first_moves_off_node_2(&mut schedule, &desired, 3);

    assert_eq!(
        moved,
        vec![
            "placement group [corridor_source, corridor_emitter]".to_string(),
            "junction side_route".to_string(),
        ]
    );
    for (identity, placement) in schedule.placement.nodes() {
        let unit = placement.single_unit();
        assert_eq!(
            unit.primary_node.as_ref(),
            Some(&node_named("node-1")),
            "{identity:?}"
        );
        assert_eq!(
            unit.assigned_nodes,
            vec![node_named("node-1"), node_named("node-2")],
            "the drained node keeps the replica of {identity:?}"
        );
    }
}

#[test]
fn drain_leaves_a_require_group_the_node_only_replicates() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let members = vec![
        placement_member("corridor_source", ModelKind::Junction),
        placement_member("corridor_emitter", ModelKind::Junction),
    ];
    let junction_replicated_on = |name: &str, replica: &str| {
        scheduled_node(name, ModelKind::Junction).placed_on(
            Some(node_named("node-1")),
            vec![node_named("node-1"), node_named(replica)],
        )
    };
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            junction_replicated_on("corridor_source", "node-2"),
            junction_replicated_on("corridor_emitter", "node-2"),
        ],
        vec![placement_group(members.clone())],
    );
    let desired = ScheduledDomain::new(
        domain,
        vec![
            junction_replicated_on("corridor_source", "node-3"),
            junction_replicated_on("corridor_emitter", "node-3"),
        ],
        vec![placement_group(members)],
    );
    let before = schedule.clone();

    let moved = first_moves_off_node_2(&mut schedule, &desired, 1);

    assert_eq!(moved, Vec::<String>::new());
    assert_eq!(schedule, before);
}

#[test]
fn drain_moves_the_partition_groups_the_node_runs_and_leaves_those_it_replicates() {
    use nervix_models::{NodeUnitRef, PlacementGroup, Unit};

    // A partitioned parametrizer has one hard group per partition over the same graph nodes. The
    // drained node replicates partition 0 and runs partition 1.
    let partitions = [Unit::partition(0), Unit::partition(1)];
    let mut groups = Vec::new();
    for partition in partitions {
        groups.push(PlacementGroup {
            members: vec![
                NodeUnitRef::new(
                    placement_member("corridor_source", ModelKind::Junction),
                    partition,
                ),
                NodeUnitRef::new(
                    placement_member("corridor_emitter", ModelKind::Junction),
                    partition,
                ),
            ],
        });
    }
    let partitioned_corridor = |hosts: [[&str; 2]; 2]| {
        let mut junctions = Vec::new();
        for name in ["corridor_source", "corridor_emitter"] {
            let mut junction = scheduled_node(name, ModelKind::Junction).with_units(&partitions);
            for (partition, [primary, replica]) in partitions.into_iter().zip(hosts) {
                assert!(junction.placement.place_unit(
                    partition,
                    Some(node_named(primary)),
                    vec![node_named(primary), node_named(replica)],
                ));
            }
            junctions.push(junction);
        }
        ScheduledDomain::new(named("payments"), junctions, groups.clone())
    };
    let mut schedule = partitioned_corridor([["node-1", "node-2"], ["node-2", "node-3"]]);
    let desired = partitioned_corridor([["node-1", "node-3"], ["node-3", "node-1"]]);

    let moved = first_moves_off_node_2(&mut schedule, &desired, 2);

    assert_eq!(
        moved,
        vec![
            "placement group [corridor_source partition 1, corridor_emitter partition 1]"
                .to_string()
        ]
    );
    let hosts = [["node-1", "node-2"], ["node-3", "node-2"]];
    for (identity, placement) in schedule.placement.nodes() {
        for (partition, [primary, replica]) in partitions.into_iter().zip(hosts) {
            let unit = &placement.units[&partition];
            assert_eq!(
                unit.primary_node.as_ref(),
                Some(&node_named(primary)),
                "{identity:?}{}",
                partition.label_suffix()
            );
            assert_eq!(
                unit.assigned_nodes,
                vec![node_named(primary), node_named(replica)],
                "{identity:?}{}",
                partition.label_suffix()
            );
        }
    }
}

#[test]
fn drain_moves_later_group_and_ungrouped_unit_past_an_unmovable_group() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let alpha_members = vec![
        placement_member("alpha_source", ModelKind::Junction),
        placement_member("alpha_target", ModelKind::Junction),
    ];
    let beta_members = vec![
        placement_member("beta_source", ModelKind::Junction),
        placement_member("beta_target", ModelKind::Junction),
    ];
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("alpha_source", ModelKind::Junction).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
            scheduled_node("alpha_target", ModelKind::Junction).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
            scheduled_node_on("beta_source", ModelKind::Junction, "node-2"),
            scheduled_node_on("beta_target", ModelKind::Junction, "node-2"),
            scheduled_node_on("gamma_dedup", ModelKind::Deduplicator, "node-2"),
        ],
        vec![
            placement_group(alpha_members.clone()),
            placement_group(beta_members.clone()),
        ],
    );
    let desired = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("alpha_source", ModelKind::Junction).placed_on(None, Vec::new()),
            scheduled_node("alpha_target", ModelKind::Junction).placed_on(None, Vec::new()),
            scheduled_node_on("beta_source", ModelKind::Junction, "node-1"),
            scheduled_node_on("beta_target", ModelKind::Junction, "node-1"),
            scheduled_node_on("gamma_dedup", ModelKind::Deduplicator, "node-3"),
        ],
        vec![
            placement_group(alpha_members),
            placement_group(beta_members),
        ],
    );
    let live_nodes = BTreeSet::from([
        node_named("node-1"),
        node_named("node-2"),
        node_named("node-3"),
    ]);
    let mut constrained = std::collections::BTreeMap::new();
    constrained.insert(
        placement_member("alpha_source", ModelKind::Junction),
        BTreeSet::new(),
    );
    let mut rules = std::collections::BTreeMap::new();
    rules.insert(
        placement_member("alpha_source", ModelKind::Junction),
        vec![named("eu_only")],
    );
    let targets = super::UnitTargets::with_constrained(
        BTreeSet::from([node_named("node-1"), node_named("node-3")]),
        constrained,
        rules,
    );
    let drained = node_named("node-2");
    let inputs = super::DrainStepInputs {
        domain: &domain,
        desired: &desired,
        node_id: &drained,
        live_voters: &live_nodes,
        targets: &targets,
    };
    let mut failed_units = BTreeSet::new();
    let mut unmoved = super::DrainUnmovedUnits::default();
    let mut outcomes = Vec::new();
    let mut ledger = super::DrainLedger {
        failed_units: &mut failed_units,
        unmoved: &mut unmoved,
        outcomes: &mut outcomes,
    };

    let first = SessionServiceImpl::next_movable_drain_step(&mut schedule, &inputs, &mut ledger);
    let second = SessionServiceImpl::next_movable_drain_step(&mut schedule, &inputs, &mut ledger);
    let third = SessionServiceImpl::next_movable_drain_step(&mut schedule, &inputs, &mut ledger);

    assert_eq!(
        first.map(|step| step.label),
        Some("placement group [beta_source, beta_target]".to_string())
    );
    assert_eq!(
        second.map(|step| step.label),
        Some("deduplicator gamma_dedup".to_string())
    );
    assert_eq!(third, None);
    assert_eq!(
        unmoved.0,
        Some(nervix_interconnect::StoppingNodeUnmoved::NowhereToMove)
    );
    assert_eq!(
        outcomes,
        vec![
            "- domain=payments placement group [alpha_source, alpha_target] owner=node-2 not \
             moved: no other live schedulable node satisfies placement node rule 'eu_only'"
                .to_string()
        ]
    );
    // The bound group stays untouched with its replica intact.
    assert_eq!(
        single_unit(&schedule, 0).assigned_nodes,
        vec![node_named("node-2"), node_named("node-3")]
    );
    assert_eq!(
        single_unit(&schedule, 1).assigned_nodes,
        vec![node_named("node-2"), node_named("node-3")]
    );
    // Both the later group and the ungrouped unit moved off node-2.
    assert_eq!(
        single_unit(&schedule, 2).primary_node.as_ref(),
        Some(&node_named("node-1"))
    );
    assert_eq!(
        single_unit(&schedule, 3).primary_node.as_ref(),
        Some(&node_named("node-1"))
    );
    assert_eq!(
        single_unit(&schedule, 4).primary_node.as_ref(),
        Some(&node_named("node-3"))
    );
}

#[test]
fn drain_reports_an_unmovable_ungrouped_unit_while_moving_other_units() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("alpha_bound", ModelKind::Junction).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
            scheduled_node_on("zeta_free", ModelKind::Junction, "node-2"),
        ],
        Vec::new(),
    );
    let desired = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("alpha_bound", ModelKind::Junction).placed_on(None, Vec::new()),
            scheduled_node_on("zeta_free", ModelKind::Junction, "node-1"),
        ],
        Vec::new(),
    );
    let live_nodes = BTreeSet::from([
        node_named("node-1"),
        node_named("node-2"),
        node_named("node-3"),
    ]);
    let mut constrained = std::collections::BTreeMap::new();
    constrained.insert(
        placement_member("alpha_bound", ModelKind::Junction),
        BTreeSet::new(),
    );
    let mut rules = std::collections::BTreeMap::new();
    rules.insert(
        placement_member("alpha_bound", ModelKind::Junction),
        vec![named("eu_only")],
    );
    let targets = super::UnitTargets::with_constrained(
        BTreeSet::from([node_named("node-1"), node_named("node-3")]),
        constrained,
        rules,
    );
    let drained = node_named("node-2");
    let inputs = super::DrainStepInputs {
        domain: &domain,
        desired: &desired,
        node_id: &drained,
        live_voters: &live_nodes,
        targets: &targets,
    };
    let mut failed_units = BTreeSet::new();
    let mut unmoved = super::DrainUnmovedUnits::default();
    let mut outcomes = Vec::new();
    let mut ledger = super::DrainLedger {
        failed_units: &mut failed_units,
        unmoved: &mut unmoved,
        outcomes: &mut outcomes,
    };

    let first = SessionServiceImpl::next_movable_drain_step(&mut schedule, &inputs, &mut ledger);
    let second = SessionServiceImpl::next_movable_drain_step(&mut schedule, &inputs, &mut ledger);

    assert_eq!(
        first.map(|step| step.label),
        Some("junction zeta_free".to_string())
    );
    assert_eq!(second, None);
    assert_eq!(
        unmoved.0,
        Some(nervix_interconnect::StoppingNodeUnmoved::NowhereToMove)
    );
    assert_eq!(
        outcomes,
        vec![
            "- domain=payments junction alpha_bound owner=node-2 not moved: no other live \
             schedulable node satisfies placement node rule 'eu_only'"
                .to_string()
        ]
    );
    assert_eq!(
        single_unit(&schedule, 0).assigned_nodes,
        vec![node_named("node-2"), node_named("node-3")]
    );
    assert_eq!(
        single_unit(&schedule, 1).primary_node.as_ref(),
        Some(&node_named("node-1"))
    );
}

#[test]
fn drain_reports_combined_rules_when_group_members_have_disjoint_node_rules() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let members = vec![
        placement_member("alpha_source", ModelKind::Junction),
        placement_member("alpha_target", ModelKind::Junction),
    ];
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node_on("alpha_source", ModelKind::Junction, "node-2"),
            scheduled_node_on("alpha_target", ModelKind::Junction, "node-2"),
            scheduled_node_on("beta_free", ModelKind::Junction, "node-2"),
        ],
        vec![placement_group(members.clone())],
    );
    let desired = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("alpha_source", ModelKind::Junction).placed_on(None, Vec::new()),
            scheduled_node("alpha_target", ModelKind::Junction).placed_on(None, Vec::new()),
            scheduled_node_on("beta_free", ModelKind::Junction, "node-1"),
        ],
        vec![placement_group(members)],
    );
    let live_nodes = BTreeSet::from([
        node_named("node-1"),
        node_named("node-2"),
        node_named("node-3"),
    ]);
    let mut constrained = std::collections::BTreeMap::new();
    constrained.insert(
        placement_member("alpha_source", ModelKind::Junction),
        BTreeSet::from([node_named("node-1")]),
    );
    constrained.insert(
        placement_member("alpha_target", ModelKind::Junction),
        BTreeSet::from([node_named("node-3")]),
    );
    let mut rules = std::collections::BTreeMap::new();
    rules.insert(
        placement_member("alpha_source", ModelKind::Junction),
        vec![named("rule_a")],
    );
    rules.insert(
        placement_member("alpha_target", ModelKind::Junction),
        vec![named("rule_b")],
    );
    let targets = super::UnitTargets::with_constrained(
        BTreeSet::from([node_named("node-1"), node_named("node-3")]),
        constrained,
        rules,
    );
    let drained = node_named("node-2");
    let inputs = super::DrainStepInputs {
        domain: &domain,
        desired: &desired,
        node_id: &drained,
        live_voters: &live_nodes,
        targets: &targets,
    };
    let mut failed_units = BTreeSet::new();
    let mut unmoved = super::DrainUnmovedUnits::default();
    let mut outcomes = Vec::new();
    let mut ledger = super::DrainLedger {
        failed_units: &mut failed_units,
        unmoved: &mut unmoved,
        outcomes: &mut outcomes,
    };

    let first = SessionServiceImpl::next_movable_drain_step(&mut schedule, &inputs, &mut ledger);

    assert_eq!(
        first.map(|step| step.label),
        Some("junction beta_free".to_string())
    );
    assert_eq!(
        outcomes,
        vec![
            "- domain=payments placement group [alpha_source, alpha_target] owner=node-2 not \
             moved: no other live schedulable node satisfies placement node rules 'rule_a', \
             'rule_b'"
                .to_string()
        ]
    );
}

#[test]
fn planned_drain_replaces_an_unavailable_replica_with_the_former_owner() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("dedup_notifications", ModelKind::Deduplicator).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
        ],
        Vec::new(),
    );
    let desired = ScheduledDomain::new(
        domain,
        vec![scheduled_node_on(
            "dedup_notifications",
            ModelKind::Deduplicator,
            "node-1",
        )],
        Vec::new(),
    );

    let moved = SessionServiceImpl::move_next_scheduled_node_for_drain(
        &mut schedule,
        &desired,
        &ClusterNodeName::parse("node-2").expect("valid name"),
        &BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
        ]),
        &super::UnitTargets::unconstrained(BTreeSet::from([named::<ClusterNodeName>("node-1")])),
    );

    assert_eq!(
        moved,
        Some(DrainMove {
            label: "deduplicator dedup_notifications".to_string(),
            promoted_replica: None,
            fallback_node: Some(ClusterNodeName::parse("node-1").expect("valid name")),
        })
    );
    assert_eq!(
        single_unit(&schedule, 0).primary_node.as_ref(),
        Some(&named::<ClusterNodeName>("node-1"))
    );
    assert_eq!(
        single_unit(&schedule, 0).assigned_nodes,
        vec![
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2")
        ]
    );
}

#[test]
fn planned_schedule_move_prefers_the_former_owner_for_the_first_replica_slot() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let current = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("dedup_notifications", ModelKind::Deduplicator).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
        ],
        Vec::new(),
    );
    let mut planned = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node("dedup_notifications", ModelKind::Deduplicator).placed_on(
                Some(node_named("node-1")),
                vec![node_named("node-1"), node_named("node-3")],
            ),
        ],
        Vec::new(),
    );

    prefer_former_owners_as_replicas(
        Some(&current),
        &mut planned,
        &[
            ClusterNodeName::parse("node-1").expect("valid name"),
            ClusterNodeName::parse("node-2").expect("valid name"),
            ClusterNodeName::parse("node-3").expect("valid name"),
        ],
    );

    assert_eq!(
        single_unit(&planned, 0).assigned_nodes,
        vec![
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2")
        ]
    );
}

#[test]
fn merge_existing_schedule_data_prefers_policy_target_when_primary_dies() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut next = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("dedup_notifications", ModelKind::Deduplicator).placed_on(
                Some(node_named("node-1")),
                vec![node_named("node-1"), node_named("node-4")],
            ),
        ],
        Vec::new(),
    );
    let existing = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node("dedup_notifications", ModelKind::Deduplicator).placed_on(
                Some(node_named("node-2")),
                vec![
                    node_named("node-2"),
                    node_named("node-3"),
                    node_named("node-4"),
                ],
            ),
        ],
        Vec::new(),
    );

    SessionServiceImpl::merge_existing_schedule_data(
        &mut next,
        Some(&existing),
        &[
            ClusterNodeName::parse("node-1").expect("valid name"),
            ClusterNodeName::parse("node-3").expect("valid name"),
        ],
    );

    assert_eq!(
        single_unit(&next, 0).primary_node.as_ref(),
        Some(&named::<ClusterNodeName>("node-1"))
    );
    assert_eq!(
        single_unit(&next, 0).assigned_nodes,
        vec![named::<ClusterNodeName>("node-1")]
    );
}

#[test]
fn merge_existing_schedule_data_falls_back_to_fresh_assignment_without_live_replica() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut next = ScheduledDomain::new(
        domain.clone(),
        vec![scheduled_node_on(
            "dedup_notifications",
            ModelKind::Deduplicator,
            "node-1",
        )],
        Vec::new(),
    );
    let existing = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node("dedup_notifications", ModelKind::Deduplicator).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
        ],
        Vec::new(),
    );

    SessionServiceImpl::merge_existing_schedule_data(
        &mut next,
        Some(&existing),
        &[ClusterNodeName::parse("node-1").expect("valid name")],
    );

    assert_eq!(
        single_unit(&next, 0).primary_node.as_ref(),
        Some(&named::<ClusterNodeName>("node-1"))
    );
    assert_eq!(
        single_unit(&next, 0).assigned_nodes,
        vec![named::<ClusterNodeName>("node-1")]
    );
}

#[test]
fn merge_existing_schedule_data_preserves_matching_ingestor_assignment() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut next = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("ingest_notifications", ModelKind::Ingestor)
                .placed_on(Some(node_named("node-2")), vec![node_named("node-2")]),
        ],
        Vec::new(),
    );
    let existing = ScheduledDomain::new(
        domain,
        vec![scheduled_node_on(
            "ingest_notifications",
            ModelKind::Ingestor,
            "node-1",
        )],
        Vec::new(),
    );

    SessionServiceImpl::merge_existing_schedule_data(
        &mut next,
        Some(&existing),
        &[
            ClusterNodeName::parse("node-1").expect("valid name"),
            ClusterNodeName::parse("node-2").expect("valid name"),
            ClusterNodeName::parse("node-3").expect("valid name"),
        ],
    );

    assert_eq!(
        single_unit(&next, 0).assigned_nodes,
        vec![named::<ClusterNodeName>("node-1")]
    );
}

/// A deduplicator's committed assignment, and the one the scheduler would give it now.
struct ReplicaMerge {
    existing: &'static [&'static str],
    desired: &'static [&'static str],
}

impl ReplicaMerge {
    fn schedule(assigned: &[&str]) -> ScheduledDomain {
        let owner = assigned.first().map(|owner| node_named(owner));
        let assigned = assigned.iter().map(|node| node_named(node)).collect();
        ScheduledDomain::new(
            named::<DomainName>("payments"),
            vec![scheduled_node("ledger", ModelKind::Deduplicator).placed_on(owner, assigned)],
            Vec::new(),
        )
    }

    /// The assignment that is published while all three servers are live.
    fn published(&self) -> Vec<ClusterNodeName> {
        let mut next = Self::schedule(self.desired);
        SessionServiceImpl::merge_existing_schedule_data(
            &mut next,
            Some(&Self::schedule(self.existing)),
            &["node-1", "node-2", "node-3"].map(node_named),
        );
        let unit = single_unit(&next, 0);
        assert_eq!(
            unit.primary_node.as_ref(),
            self.existing
                .first()
                .map(|owner| node_named(owner))
                .as_ref(),
            "a unit never changes its owner to gain a replica"
        );
        unit.assigned_nodes.clone()
    }
}

#[test]
fn a_unit_gains_the_replicas_it_lacks_beside_its_owner_and_those_it_has() {
    let first_replica = ReplicaMerge {
        existing: &["node-1"],
        desired: &["node-2", "node-3"],
    };
    assert_eq!(
        first_replica.published(),
        ["node-1", "node-2"].map(node_named)
    );
    let second_replica = ReplicaMerge {
        existing: &["node-1", "node-3"],
        desired: &["node-2", "node-3", "node-1"],
    };
    assert_eq!(
        second_replica.published(),
        ["node-1", "node-3", "node-2"].map(node_named)
    );
}

#[test]
fn a_unit_with_every_replica_asked_for_keeps_its_assignment() {
    let elsewhere = ReplicaMerge {
        existing: &["node-1", "node-3"],
        desired: &["node-2", "node-1"],
    };
    assert_eq!(elsewhere.published(), ["node-1", "node-3"].map(node_named));
    let fewer = ReplicaMerge {
        existing: &["node-1", "node-3", "node-2"],
        desired: &["node-2", "node-1"],
    };
    assert_eq!(
        fewer.published(),
        ["node-1", "node-3", "node-2"].map(node_named),
        "asking for fewer replicas takes none away"
    );
}

/// An ingestor of an HTTP endpoint, which runs on every node of `nodes`.
fn endpoint_intake(nodes: Vec<ClusterNodeName>) -> NodeSchedule {
    let template = scheduled_node("source", ModelKind::Ingestor);
    let Model::Ingestor(mut ingestor) = template.node.config.as_ref().clone() else {
        panic!("the fixture creates an ingestor");
    };
    ingestor.input =
        nervix_models::IngestorInput::Transport(nervix_models::TransportIngestorInput {
            source: nervix_models::IngestorEntity::Http(nervix_models::HttpIngestor::Endpoint(
                nervix_models::HttpEndpointIngestor {
                    endpoint: named("ingress"),
                    mode: nervix_models::EndpointIngestMode::NoAck,
                    quiesce: nervix_models::IngestQuiesceMode::EndpointBuffer {
                        max_size: "1MiB".to_string(),
                        response: nervix_models::EndpointPauseResponse::Immediate,
                    },
                },
            )),
            codec: named("event_codec"),
        });
    NodeSchedule::new(Model::Ingestor(ingestor), template.node.schema_fingerprint)
        .placed_on(nodes.first().cloned(), nodes)
}

/// A stopping node's save asks which domains the nodes that stay run a part of: only those go on
/// without it. An endpoint's ingestor runs on every node, so it says nothing about where the rest
/// of its domain runs.
#[test]
fn a_domain_goes_on_where_a_staying_node_runs_a_part_of_it() {
    let staying = BTreeSet::from([node_named("node-2"), node_named("node-3")]);
    let every_node = vec![
        node_named("node-1"),
        node_named("node-2"),
        node_named("node-3"),
    ];
    let schedule = [
        ScheduledDomain::new(
            named("ends_here"),
            vec![
                endpoint_intake(every_node.clone()),
                scheduled_node_on("deliver", ModelKind::Emitter, "node-1"),
            ],
            Vec::new(),
        ),
        ScheduledDomain::new(
            named("only_its_replicas_stay"),
            vec![
                scheduled_node("count", ModelKind::Deduplicator)
                    .placed_on(Some(node_named("node-1")), every_node.clone()),
            ],
            Vec::new(),
        ),
        ScheduledDomain::new(
            named("reads_on_a_staying_node"),
            vec![
                scheduled_node_on("read", ModelKind::Ingestor, "node-3"),
                scheduled_node_on("deliver", ModelKind::Emitter, "node-1"),
            ],
            Vec::new(),
        ),
        ScheduledDomain::new(
            named("runs_on_a_node_that_left"),
            vec![scheduled_node_on("read", ModelKind::Ingestor, "node-4")],
            Vec::new(),
        ),
        ScheduledDomain::new(named("runs_nothing"), Vec::new(), Vec::new()),
    ]
    .into_iter()
    .collect::<ClusterSchedule>();

    assert_eq!(
        super::domains_elsewhere::domains_run_on(&schedule, &staying),
        BTreeSet::from([named::<DomainName>("reads_on_a_staying_node")])
    );
    assert_eq!(
        super::domains_elsewhere::domains_run_on(&schedule, &BTreeSet::new()),
        BTreeSet::new(),
        "no domain goes on once no other node stays"
    );
}

#[test]
fn server_intakes_follow_live_membership_through_schedule_reconciliation() {
    let domain = named::<DomainName>("payments");
    let desired = ScheduledDomain::new(
        domain,
        vec![endpoint_intake(vec![node_named("node-2")])],
        Vec::new(),
    );
    let live = [
        node_named("node-1"),
        node_named("node-2"),
        node_named("node-3"),
    ];
    for predecessor in [None, Some(&desired)] {
        let mut next = desired.clone();
        SessionServiceImpl::merge_existing_schedule_data(&mut next, predecessor, &live);
        assert_eq!(single_unit(&next, 0).assigned_nodes, live);
        let intake = next
            .nodes()
            .next()
            .expect("the fixture schedules its ingestor");
        assert!(live.iter().all(|node| intake.executes_on(node)));
        let previous = next.clone();
        SessionServiceImpl::merge_existing_schedule_data(&mut next, Some(&previous), &live[..2]);
        assert_eq!(single_unit(&next, 0).assigned_nodes, live[..2]);
    }
}

#[test]
fn merge_existing_schedule_data_rejects_a_split_require_group() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let members = vec![
        placement_member("corridor_source", ModelKind::Junction),
        placement_member("corridor_emitter", ModelKind::Junction),
    ];
    let mut next = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node_on("corridor_source", ModelKind::Junction, "node-1"),
            scheduled_node_on("corridor_emitter", ModelKind::Junction, "node-1"),
        ],
        vec![placement_group(members.clone())],
    );
    let existing = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node_on("corridor_source", ModelKind::Junction, "node-2"),
            scheduled_node_on("corridor_emitter", ModelKind::Junction, "node-3"),
        ],
        vec![placement_group(members)],
    );

    SessionServiceImpl::merge_existing_schedule_data(
        &mut next,
        Some(&existing),
        &[
            ClusterNodeName::parse("node-1").expect("valid name"),
            ClusterNodeName::parse("node-2").expect("valid name"),
            ClusterNodeName::parse("node-3").expect("valid name"),
        ],
    );

    assert!(
        next.placement
            .nodes()
            .all(|(_, node)| node.single_unit().primary_node.as_ref()
                == Some(&ClusterNodeName::parse("node-1").expect("valid name")))
    );
    assert_eq!(group_host(&next), Some(&named::<ClusterNodeName>("node-1")));
}

#[test]
fn merge_existing_schedule_data_preserves_an_intact_require_group() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let members = vec![
        placement_member("corridor_source", ModelKind::Junction),
        placement_member("corridor_emitter", ModelKind::Junction),
    ];
    let mut next = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node_on("corridor_source", ModelKind::Junction, "node-1"),
            scheduled_node_on("corridor_emitter", ModelKind::Junction, "node-1"),
        ],
        vec![placement_group(members.clone())],
    );
    let existing = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node_on("corridor_source", ModelKind::Junction, "node-2"),
            scheduled_node_on("corridor_emitter", ModelKind::Junction, "node-2"),
        ],
        vec![placement_group(members)],
    );

    SessionServiceImpl::merge_existing_schedule_data(
        &mut next,
        Some(&existing),
        &[
            ClusterNodeName::parse("node-1").expect("valid name"),
            ClusterNodeName::parse("node-2").expect("valid name"),
        ],
    );

    assert!(
        next.placement
            .nodes()
            .all(|(_, node)| node.single_unit().primary_node.as_ref()
                == Some(&ClusterNodeName::parse("node-2").expect("valid name")))
    );
    assert_eq!(group_host(&next), Some(&named::<ClusterNodeName>("node-2")));
}

#[test]
fn drain_relocates_a_require_group_as_one_unit() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let members = vec![
        placement_member("corridor_source", ModelKind::Junction),
        placement_member("corridor_emitter", ModelKind::Junction),
    ];
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node_on("corridor_source", ModelKind::Junction, "node-2"),
            scheduled_node_on("corridor_emitter", ModelKind::Junction, "node-2"),
        ],
        vec![placement_group(members.clone())],
    );
    let desired = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node_on("corridor_source", ModelKind::Junction, "node-1"),
            scheduled_node_on("corridor_emitter", ModelKind::Junction, "node-1"),
        ],
        vec![placement_group(members)],
    );

    let moved = SessionServiceImpl::move_next_scheduled_node_for_drain(
        &mut schedule,
        &desired,
        &ClusterNodeName::parse("node-2").expect("valid name"),
        &BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
            named::<ClusterNodeName>("node-3"),
        ]),
        &super::UnitTargets::unconstrained(BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-3"),
        ])),
    );

    assert!(moved.is_some());
    assert!(
        schedule
            .placement
            .nodes()
            .all(|(_, node)| node.single_unit().primary_node.as_ref()
                == Some(&ClusterNodeName::parse("node-1").expect("valid name")))
    );
    assert_eq!(
        group_host(&schedule),
        Some(&named::<ClusterNodeName>("node-1"))
    );
}

#[test]
fn failover_relocates_a_require_group_to_one_target() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let members = vec![
        placement_member("corridor_source", ModelKind::Junction),
        placement_member("corridor_emitter", ModelKind::Junction),
    ];
    let mut schedule = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node("corridor_source", ModelKind::Junction).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
            scheduled_node("corridor_emitter", ModelKind::Junction).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-1")],
            ),
        ],
        vec![placement_group(members)],
    );

    let moves = SessionServiceImpl::failover_unavailable_scheduled_nodes(
        &mut schedule,
        None,
        &BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-3"),
        ]),
        &super::UnitTargets::unconstrained(BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-3"),
        ])),
    );

    assert!(!moves.is_empty());
    let group_host = group_host(&schedule).expect("require group must retain a host");
    assert!(
        schedule
            .placement
            .nodes()
            .all(|(_, node)| node.single_unit().primary_node.as_ref() == Some(group_host))
    );
}

/// The domain of a hard group whose deduplicators are placed as `first` and `second` say. The first
/// name of each is the owner.
fn deduplicators_together(first: &[&str], second: &[&str]) -> ScheduledDomain {
    let mut nodes = Vec::new();
    for (name, assigned) in [("first_seen", first), ("second_seen", second)] {
        let assigned = assigned.iter().copied().map(node_named).collect::<Vec<_>>();
        nodes.push(
            scheduled_node(name, ModelKind::Deduplicator)
                .placed_on(assigned.first().cloned(), assigned),
        );
    }
    ScheduledDomain::new(
        named("payments"),
        nodes,
        vec![placement_group(vec![
            placement_member("first_seen", ModelKind::Deduplicator),
            placement_member("second_seen", ModelKind::Deduplicator),
        ])],
    )
}

/// Node-2 ran the group. The second member joined it after the loss, so it runs on another node. No
/// copy of either member decides against that one: moving the member off it would leave behind what
/// it has seen since its last copy.
#[test]
fn failover_sends_the_lost_members_of_a_group_to_the_one_that_runs() {
    let live = ["node-1", "node-3", "node-4"].map(node_named);
    let live = BTreeSet::from(live);
    let targets = super::UnitTargets::unconstrained(live.clone());
    for (lost, runs) in [
        // Node-4 has a copy of both.
        (vec!["node-2", "node-4"], vec!["node-1", "node-4"]),
        (vec!["node-2", "node-4"], vec!["node-3", "node-4"]),
        // No node has a copy of both, or of either.
        (vec!["node-2", "node-4"], vec!["node-3", "node-1"]),
        (vec!["node-2"], vec!["node-3"]),
    ] {
        for (first, second) in [(&lost, &runs), (&runs, &lost)] {
            let before = deduplicators_together(first, second);
            let mut after = before.clone();
            let moves = SessionServiceImpl::failover_unavailable_scheduled_nodes(
                &mut after, None, &live, &targets,
            );
            assert_eq!(moves.len(), 1, "the group moves once");
            let server = node_named(runs[0]);
            for (position, assigned) in [first, second].into_iter().enumerate() {
                let unit = placement(&after, position).single_unit();
                assert_eq!(unit.primary_node.as_ref(), Some(&server), "{assigned:?}");
                let transition = unit.ownership_transition.as_ref();
                assert_eq!(
                    transition.map(|transition| (&transition.source, &transition.destination)),
                    (assigned == &lost).then_some((&node_named("node-2"), &server)),
                    "{assigned:?}: only the member that was lost changes its owner"
                );
            }
        }
    }
}

/// The node of the running member takes no new unit, so the group goes to one that does.
#[test]
fn failover_takes_a_group_off_a_node_that_does_not_take_its_lost_members() {
    let live = BTreeSet::from(["node-1", "node-3"].map(node_named));
    let mut schedule = deduplicators_together(&["node-2"], &["node-3"]);
    let moves = SessionServiceImpl::failover_unavailable_scheduled_nodes(
        &mut schedule,
        None,
        &live,
        &super::UnitTargets::unconstrained(BTreeSet::from([node_named("node-1")])),
    );
    assert_eq!(moves.len(), 1);
    assert_eq!(group_host(&schedule), Some(&node_named("node-1")));
}

#[test]
fn failover_starts_a_new_guest_state_lifetime_for_every_branch() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut schedule = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node("counting_guest", ModelKind::WasmProcessor).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
        ],
        Vec::new(),
    );

    let moves = SessionServiceImpl::failover_unavailable_scheduled_nodes(
        &mut schedule,
        None,
        &BTreeSet::from([node_named("node-1"), node_named("node-3")]),
        &super::UnitTargets::unconstrained(BTreeSet::from([
            node_named("node-1"),
            node_named("node-3"),
        ])),
    );

    assert!(!moves.is_empty());
    let mut replaced = WasmStateGenerations::first();
    replaced.begin_every_branch();
    let recovered = placement(&schedule, 0);
    assert_eq!(
        recovered.single_unit().primary_node.as_ref(),
        Some(&node_named("node-3"))
    );
    assert!(recovered.single_unit().ownership_transition.is_some());
    assert_eq!(recovered.wasm_state_generations(), Some(&replaced));
}

#[test]
fn forced_recovery_preserves_the_complete_healthy_partition_inside_and_outside_a_hard_group() {
    use nervix_models::{
        CreateSchema, NodeParametrization, NodeUnitRef, ParseAsType, PlacementGroup,
        ResolvedParametrization, SchemaField, Unit,
    };

    let parametrization = ResolvedParametrization::parametrized(
        named("tenants"),
        CreateSchema {
            labels: Default::default(),
            name: named("tenant_key"),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        },
        nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16)),
    );
    let partitioned = |name, kind| {
        let mut node = scheduled_node(name, kind);
        let selection = NodeParametrization::ParametrizedBy {
            parametrizer: named("tenants"),
        };
        match node.node.config.as_mut() {
            Model::WasmProcessor(processor) => processor.parametrized_by = selection,
            Model::Junction(processor) => processor.parametrized_by = selection,
            _ => panic!("this fixture declares a partitioned processor"),
        }
        let mut node = node.with_resolved_parametrization(Some(parametrization.clone()));
        assert!(node.placement.place_unit(
            Unit::partition(0),
            Some(node_named("node-2")),
            vec![node_named("node-2"), node_named("node-3")],
        ));
        assert!(node.placement.place_unit(
            Unit::partition(1),
            Some(node_named("node-1")),
            vec![node_named("node-1"), node_named("node-3")],
        ));
        node
    };
    for grouped in [false, true] {
        let guest = partitioned("counting_guest", ModelKind::WasmProcessor);
        let mate = partitioned("forward", ModelKind::Junction);
        let healthy_guest = guest.placement.units[&Unit::partition(1)].clone();
        let healthy_mate = mate.placement.units[&Unit::partition(1)].clone();
        let groups = if grouped {
            (0..2)
                .map(|index| PlacementGroup {
                    members: vec![
                        NodeUnitRef::new(guest.identity(), Unit::partition(index)),
                        NodeUnitRef::new(mate.identity(), Unit::partition(index)),
                    ],
                })
                .collect()
        } else {
            Vec::new()
        };
        let mut schedule = ScheduledDomain::new(named("payments"), vec![guest, mate], groups);
        let live = BTreeSet::from([node_named("node-1"), node_named("node-3")]);
        let moves = SessionServiceImpl::failover_unavailable_scheduled_nodes(
            &mut schedule,
            None,
            &live,
            &super::UnitTargets::unconstrained((live).clone()),
        );
        assert!(!moves.is_empty());
        let guest = placement(&schedule, 0);
        let mate = placement(&schedule, 1);
        assert_eq!(
            guest.units[&Unit::partition(1)],
            healthy_guest,
            "grouped={grouped}"
        );
        assert_eq!(
            mate.units[&Unit::partition(1)],
            healthy_mate,
            "grouped={grouped}"
        );
        let mut recovered = WasmStateGenerations::first();
        recovered.begin_every_branch();
        assert_eq!(
            guest.units[&Unit::partition(0)]
                .wasm_state_generations
                .as_ref(),
            Some(&recovered),
        );
    }
}

#[test]
fn a_planned_drain_keeps_the_guest_state_lifetime() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![scheduled_node_on(
            "counting_guest",
            ModelKind::WasmProcessor,
            "node-2",
        )],
        Vec::new(),
    );
    let desired = ScheduledDomain::new(
        domain,
        vec![scheduled_node_on(
            "counting_guest",
            ModelKind::WasmProcessor,
            "node-1",
        )],
        Vec::new(),
    );

    let moved = SessionServiceImpl::move_next_scheduled_node_for_drain(
        &mut schedule,
        &desired,
        &node_named("node-2"),
        &BTreeSet::from([node_named("node-1"), node_named("node-2")]),
        &super::UnitTargets::unconstrained(BTreeSet::from([node_named("node-1")])),
    );

    assert!(moved.is_some());
    let drained = placement(&schedule, 0);
    assert_eq!(
        drained.single_unit().primary_node.as_ref(),
        Some(&node_named("node-1"))
    );
    assert!(drained.single_unit().ownership_transition.is_some());
    assert_eq!(
        drained.wasm_state_generations(),
        Some(&WasmStateGenerations::first())
    );
}

#[test]
fn merge_existing_schedule_data_continues_guest_state_lifetimes() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut existing_guest =
        scheduled_node_on("counting_guest", ModelKind::WasmProcessor, "node-1");
    existing_guest.placement.begin_wasm_state_generation();
    let existing = ScheduledDomain::new(domain.clone(), vec![existing_guest], Vec::new());
    let mut next = ScheduledDomain::new(
        domain,
        vec![scheduled_node_on(
            "counting_guest",
            ModelKind::WasmProcessor,
            "node-1",
        )],
        Vec::new(),
    );

    SessionServiceImpl::merge_existing_schedule_data(
        &mut next,
        Some(&existing),
        &[node_named("node-1")],
    );

    assert_eq!(
        placement(&next, 0).wasm_state_generations(),
        placement(&existing, 0).wasm_state_generations()
    );
    assert_ne!(
        placement(&next, 0).wasm_state_generations(),
        Some(&WasmStateGenerations::first())
    );
}

/// A rebinding publishes the same processor against another resource version, so merging it over
/// the running schedule is where the guest state of every branch loses its previous lifetime.
#[test]
fn merge_existing_schedule_data_starts_a_new_lifetime_for_a_rebound_module() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let existing = ScheduledDomain::new(
        domain.clone(),
        vec![scheduled_node_on(
            "counting_guest",
            ModelKind::WasmProcessor,
            "node-1",
        )],
        Vec::new(),
    );
    let mut rebound_node = scheduled_node_on("counting_guest", ModelKind::WasmProcessor, "node-1");
    let Model::WasmProcessor(rebound) = rebound_node.node.config.as_mut() else {
        panic!("the fixture configures a WASM processor");
    };
    rebound.resource_version = 2;
    let mut next = ScheduledDomain::new(domain, vec![rebound_node], Vec::new());

    SessionServiceImpl::merge_existing_schedule_data(
        &mut next,
        Some(&existing),
        &[node_named("node-1")],
    );

    let mut replaced = WasmStateGenerations::first();
    replaced.begin_every_branch();
    assert_eq!(
        placement(&next, 0).wasm_state_generations(),
        Some(&replaced)
    );
}

/// Tightened limits leave the module binding alone, so every branch keeps the guest state it has.
#[test]
fn merge_existing_schedule_data_keeps_lifetimes_through_a_limits_change() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let existing = ScheduledDomain::new(
        domain.clone(),
        vec![scheduled_node_on(
            "counting_guest",
            ModelKind::WasmProcessor,
            "node-1",
        )],
        Vec::new(),
    );
    let mut tightened_node =
        scheduled_node_on("counting_guest", ModelKind::WasmProcessor, "node-1");
    let Model::WasmProcessor(tightened) = tightened_node.node.config.as_mut() else {
        panic!("the fixture configures a WASM processor");
    };
    tightened.limits.max_fuel = nonzero!(500_000u64);
    let mut next = ScheduledDomain::new(domain, vec![tightened_node], Vec::new());

    SessionServiceImpl::merge_existing_schedule_data(
        &mut next,
        Some(&existing),
        &[node_named("node-1")],
    );

    assert_eq!(
        placement(&next, 0).wasm_state_generations(),
        Some(&WasmStateGenerations::first())
    );
}

#[test]
fn failover_does_not_promote_a_cordoned_live_replica() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut schedule = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node("dedup_notifications", ModelKind::Deduplicator).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
        ],
        Vec::new(),
    );

    let moves = SessionServiceImpl::failover_unavailable_scheduled_nodes(
        &mut schedule,
        None,
        &BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-3"),
        ]),
        &super::UnitTargets::unconstrained(BTreeSet::from([named::<ClusterNodeName>("node-1")])),
    );

    assert!(!moves.is_empty());
    assert_eq!(
        single_unit(&schedule, 0).primary_node.as_ref(),
        Some(&named::<ClusterNodeName>("node-1"))
    );
}

#[test]
fn failover_promotes_live_replica_before_policy_target() {
    let domain = DomainName::parse("payments").expect("valid domain");
    let mut schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_node("dedup_notifications", ModelKind::Deduplicator).placed_on(
                Some(node_named("node-2")),
                vec![node_named("node-2"), node_named("node-3")],
            ),
        ],
        Vec::new(),
    );
    let desired = ScheduledDomain::new(
        domain,
        vec![
            scheduled_node("dedup_notifications", ModelKind::Deduplicator).placed_on(
                Some(node_named("node-1")),
                vec![node_named("node-1"), node_named("node-3")],
            ),
        ],
        Vec::new(),
    );

    let moves = SessionServiceImpl::failover_unavailable_scheduled_nodes(
        &mut schedule,
        Some(&desired),
        &BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-3"),
        ]),
        &super::UnitTargets::unconstrained(BTreeSet::from([
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-3"),
        ])),
    );

    assert_eq!(
        moves,
        vec![DrainMove {
            label: "deduplicator dedup_notifications".to_string(),
            promoted_replica: Some(ClusterNodeName::parse("node-3").expect("valid name")),
            fallback_node: None,
        }]
    );
    assert_eq!(
        single_unit(&schedule, 0).primary_node.as_ref(),
        Some(&named::<ClusterNodeName>("node-3"))
    );
    assert_eq!(
        single_unit(&schedule, 0).assigned_nodes,
        vec![
            named::<ClusterNodeName>("node-3"),
            named::<ClusterNodeName>("node-1")
        ]
    );
}
