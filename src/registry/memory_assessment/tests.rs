//! Tests of what an operator is shown of a change's memory.

use nervix_models::{
    AddedUnits, AwaitingMemory, ModelKind, NodeShortfall, PlanBasis, PlannedUnitRange,
};
use nonzero_ext::nonzero;

use super::*;
use crate::registry::{
    memory_fixtures::{MIB, ShopServers, node, reported_topics, server_of, shop_graph, single},
    test_fixtures::named,
};

/// Orders pass a junction with `request` and are copied from there into batches of up to 1 MiB.
fn forwarding(request: &str) -> String {
    format!(
        "CREATE RELAY incoming SCHEMA orders UNPARAMETRIZED;
         CREATE RELAY sent SCHEMA orders UNPARAMETRIZED;
         CREATE JUNCTION forward FROM incoming UNPARAMETRIZED {request}
           TO sent INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;"
    )
}

const ARCHIVE: &str = "
    CREATE RELAY archived SCHEMA orders UNPARAMETRIZED;
    CREATE JUNCTION archive FROM sent UNPARAMETRIZED
      TO archived INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 3MiB;
";

fn server(name: &str) -> ClusterNodeName {
    named(name)
}

fn assessed<'a>(assessment: &'a MemoryAssessment, kind: ModelKind, name: &str) -> &'a AssessedNode {
    let node = node(kind, name);
    assessment
        .nodes
        .iter()
        .find(|assessed| *assessed.plan.node() == node)
        .unwrap_or_else(|| panic!("{node:?} is assessed: {:?}", assessment.nodes))
}

fn names(assessment: &MemoryAssessment) -> Vec<String> {
    let nodes = assessment.nodes.iter();
    nodes
        .map(|assessed| assessed.plan.node().identifier.as_str().to_string())
        .collect()
}

/// The nodes a warning names for each server that is short.
fn shortfalls(assessment: &MemoryAssessment) -> Vec<(String, Vec<NodeShortfall>)> {
    let shortfalls = assessment.warnings().shortfalls.into_iter();
    shortfalls
        .map(|shortfall| (shortfall.server.as_str().to_string(), shortfall.nodes))
        .collect()
}

#[test]
fn a_change_is_assessed_for_what_it_adds_and_not_for_what_was_there() {
    let servers = ShopServers::with_room(&[Some(8 * MIB)]);
    let first = shop_graph(&forwarding("MEMORY REQUEST 2MiB"));
    let base = servers.place(&first, None);
    let assessment = servers.assess(&first, None, &base);
    assert_eq!(names(&assessment), ["forward", "incoming", "sent"]);
    assert_eq!(
        assessed(&assessment, ModelKind::Junction, "forward")
            .plan
            .added_to(&server("node-1")),
        AddedUnits {
            units: 1,
            planned: PlannedMemory::Exactly(2 * MIB),
        }
    );
    assert!(assessment.warnings().is_empty());

    let changed = shop_graph(&format!("{}{ARCHIVE}", forwarding("MEMORY REQUEST 2MiB")));
    let placed = servers.place(&changed, Some(&base));
    let assessment = servers.assess(&changed, Some(&base), &placed);
    assert_eq!(names(&assessment), ["archive", "archived"]);

    let unchanged = servers.assess(&changed, Some(&placed), &placed);
    assert_eq!(names(&unchanged), Vec::<String>::new());
    assert_eq!(
        unchanged.servers, servers.rooms,
        "the room of every server is shown whatever the change adds"
    );
}

#[test]
fn a_figure_that_is_raised_counts_whole_and_one_that_is_lowered_counts_nothing() {
    let servers = ShopServers::with_room(&[Some(3 * MIB - 1)]);
    let base = servers.place(&shop_graph(&forwarding("MEMORY REQUEST 2MiB")), None);
    let change = |request: &str| {
        let changed = shop_graph(&forwarding(request));
        let placed = servers.place(&changed, Some(&base));
        servers.assess(&changed, Some(&base), &placed)
    };

    let raised = change("MEMORY REQUEST 3MiB");
    assert_eq!(names(&raised), ["forward"]);
    assert_eq!(
        shortfalls(&raised),
        [(
            "node-1".to_string(),
            vec![NodeShortfall {
                node: node(ModelKind::Junction, "forward"),
                units: nonzero!(1u64),
                planned: PlannedMemory::Exactly(3 * MIB),
                basis: PlanBasis::Request,
                elsewhere: None,
            }]
        )]
    );

    let lowered = change("MEMORY REQUEST 1MiB");
    let forward = &assessed(&lowered, ModelKind::Junction, "forward").plan;
    assert_eq!(forward.planned(), PlannedMemory::Exactly(MIB));
    assert_eq!(forward.added_to(&server("node-1")), AddedUnits::default());
    assert_eq!(
        forward.planned_on(&server("node-1")),
        PlannedMemory::Exactly(MIB),
        "the unit still runs there"
    );
}

#[test]
fn an_exact_fit_raises_no_warning_and_one_byte_more_does() {
    let graph = shop_graph(&forwarding("MEMORY REQUEST 2MiB"));
    let warned = |room: u64| {
        let servers = ShopServers::with_room(&[Some(room)]);
        let placed = servers.place(&graph, None);
        let assessment = servers.assess(&graph, None, &placed);
        let shortfalls = assessment.warnings().shortfalls;
        shortfalls
            .first()
            .and_then(|shortfall| shortfall.short_by())
    };
    // The junction's request and the one batch the relay after it holds.
    assert_eq!(warned(3 * MIB), None);
    assert_eq!(warned(3 * MIB - 1), Some(PlannedMemory::Exactly(1)));
}

#[test]
fn a_node_that_does_not_fit_names_a_server_that_has_the_room() {
    let graph = shop_graph(&forwarding(""));
    let on = |rooms: &[Option<u64>], adjust: fn(&mut ShopServers)| {
        let mut servers = ShopServers::with_room(rooms);
        let placed = servers.place(&graph, None);
        assert_eq!(server_of(&placed, ModelKind::Junction, "forward"), "node-1");
        adjust(&mut servers);
        let assessment = servers.assess(&graph, None, &placed);
        let forward = assessed(&assessment, ModelKind::Junction, "forward");
        let found = forward.elsewhere.get(&server("node-1"));
        found.map(|server| server.as_str().to_string())
    };
    let named = |name: &str| Some(name.to_string());
    let full = Some(0);
    assert_eq!(on(&[full, Some(MIB)], |_| {}), named("node-2"));
    assert_eq!(on(&[full, Some(MIB - 1)], |_| {}), None);
    assert_eq!(
        on(&[full, Some(2 * MIB), Some(3 * MIB), Some(3 * MIB)], |_| {}),
        named("node-3"),
        "the one that is left with the most, and the first of two that are alike"
    );
    assert_eq!(on(&[full, None], |_| {}), None, "nothing is known of it");
    assert_eq!(
        on(&[full, Some(MIB)], |servers| {
            servers.candidates.remove(&server("node-2"));
        }),
        None,
        "it takes no new units"
    );
}

#[test]
fn a_server_that_placement_rules_refuse_is_never_named() {
    let rules = "CREATE PLACEMENT home FOR forward REQUIRE NODES WHERE node.name = 'node-1';";
    let servers = ShopServers::with_room(&[Some(0), Some(64 * MIB)]);
    for (rule, elsewhere) in [("", Some(server("node-2"))), (rules, None)] {
        let graph = shop_graph(&format!("{}{rule}", forwarding("")));
        let placed = servers.place(&graph, None);
        let assessment = servers.assess(&graph, None, &placed);
        let forward = assessed(&assessment, ModelKind::Junction, "forward");
        assert_eq!(
            forward.elsewhere.get(&server("node-1")),
            elsewhere.as_ref(),
            "'{rule}'"
        );
    }
}

#[test]
fn a_server_is_named_only_with_room_for_everything_that_must_go_there_together() {
    let together = "CREATE PLACEMENT together FROM forward TO archive REQUIRE COLOCATION;";
    let graph = shop_graph(&format!("{}{ARCHIVE}{together}", forwarding("")));
    let elsewhere = |room: u64| {
        let servers = ShopServers::with_room(&[Some(0), Some(room)]);
        let placed = servers.place(&graph, None);
        let assessment = servers.assess(&graph, None, &placed);
        let mut found = Vec::new();
        for name in ["forward", "archive"] {
            let node = assessed(&assessment, ModelKind::Junction, name);
            found.push(node.elsewhere.get(&server("node-1")).cloned());
        }
        found
    };
    // The junctions flush 1 MiB and 3 MiB, and the relay between them holds one batch.
    assert_eq!(
        elsewhere(5 * MIB),
        [Some(server("node-2")), Some(server("node-2"))]
    );
    assert_eq!(elsewhere(4 * MIB - 1), [None, None]);
}

#[test]
fn a_node_that_every_server_runs_counts_on_each_live_one() {
    let graph = shop_graph(
        "CREATE RELAY posted SCHEMA orders UNPARAMETRIZED;
         CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
           ON QUIESCE BUFFER MAX SIZE 4MiB RESPOND IMMEDIATE DECODE USING order_codec
           TO posted INHERIT ALL UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 1MiB;",
    );
    let servers = ShopServers::with_room(&[Some(64 * MIB), Some(5 * MIB - 1), None]);
    let placed = servers.place(&graph, None);
    let assessment = servers.assess(&graph, None, &placed);
    let intake = assessed(&assessment, ModelKind::Ingestor, "intake");
    for name in ["node-1", "node-2", "node-3"] {
        assert_eq!(
            intake.plan.added_to(&server(name)),
            AddedUnits {
                units: 1,
                planned: PlannedMemory::Exactly(5 * MIB),
            },
            "{name}"
        );
    }
    assert_eq!(
        shortfalls(&assessment),
        [(
            "node-2".to_string(),
            vec![NodeShortfall {
                node: node(ModelKind::Ingestor, "intake"),
                units: nonzero!(1u64),
                planned: PlannedMemory::Exactly(5 * MIB),
                basis: PlanBasis::Maximum,
                elsewhere: None,
            }]
        )],
        "it runs on every server, so no other one is named"
    );

    let mut grown = servers.clone();
    grown.live.push(server("node-4"));
    let later = grown.assess(&graph, Some(&placed), &placed);
    assert_eq!(
        names(&later),
        Vec::<String>::new(),
        "a server that joined runs it without the change"
    );
}

#[test]
fn each_partition_counts_on_the_server_that_runs_it() {
    let graph = shop_graph(
        "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 6
           EVICT LRU;
         CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY sent SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE JUNCTION forward FROM incoming PARAMETRIZED BY by_tenant MEMORY REQUEST 1MiB
           TO sent INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;",
    );
    let servers = ShopServers::with_room(&[Some(64 * MIB), Some(64 * MIB)]);
    let base = servers.place(&graph, None);
    let assessment = servers.assess(&graph, None, &base);
    let forward = &assessed(&assessment, ModelKind::Junction, "forward").plan;
    let PlannedUnits::Scheduled { runs } = forward.units() else {
        panic!("the partitions are known: {forward:?}");
    };
    let one = || UnitsOnServer {
        units: nonzero!(1u64),
        added: 1,
    };
    let by_run = runs.iter().map(|run| (run.range, run.servers.clone()));
    assert_eq!(
        by_run.collect::<Vec<_>>(),
        [
            (
                PlannedUnitRange::Partitions { first: 0, last: 1 },
                BTreeMap::from([(server("node-1"), one()), (server("node-2"), one())]),
            ),
            (
                PlannedUnitRange::Partitions { first: 2, last: 3 },
                BTreeMap::from([(server("node-1"), one()), (server("node-2"), one())]),
            ),
        ]
    );
    for name in ["node-1", "node-2"] {
        assert_eq!(
            forward.added_to(&server(name)).planned,
            PlannedMemory::Exactly(3 * MIB),
            "two branches of one partition and one of another: {name}"
        );
    }

    let mut moved = base.clone();
    let partition = NodeUnitRef::new(node(ModelKind::Junction, "forward"), Unit::partition(0));
    let ran_on = moved
        .placement
        .unit(&partition)
        .and_then(|unit| unit.execution_node())
        .expect("the partition runs")
        .clone();
    let other = match ran_on.as_str() {
        "node-1" => server("node-2"),
        _ => server("node-1"),
    };
    let unit = moved
        .placement
        .unit_mut(&partition)
        .expect("the partition runs");
    unit.primary_node = Some(other.clone());
    unit.assigned_nodes = vec![other.clone()];
    let assessment = servers.assess(&graph, Some(&base), &moved);
    assert_eq!(names(&assessment), ["forward"]);
    let forward = &assessed(&assessment, ModelKind::Junction, "forward").plan;
    assert_eq!(
        forward.added_to(&other),
        AddedUnits {
            units: 1,
            planned: PlannedMemory::Exactly(2 * MIB),
        },
        "the change brings one partition there"
    );
    assert_eq!(forward.added_to(&ran_on), AddedUnits::default());
    assert_eq!(forward.planned_on(&other), PlannedMemory::Exactly(5 * MIB));
}

/// A reader whose partitions are those of its topic.
fn followed(max_branches: u64) -> String {
    format!(
        "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED
           MAX BRANCHES {max_branches} EVICT LRU;
         CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE KAFKA TOPIC INGESTOR reader FROM broker TOPIC 'orders' OFFSET BY DOMAIN
           INSTANCES PER TRANSPORT PARTITION MODE NO ACK ON QUIESCE SUSPEND
           DECODE USING order_codec MEMORY REQUEST 2MiB
           TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
             FLUSH EACH 1s MAX BATCH SIZE 1MiB;"
    )
}

#[test]
fn a_node_without_partitions_yet_is_shown_with_its_total_and_no_server() {
    let graph = shop_graph(&followed(3_000));
    let servers = ShopServers::with_room(&[Some(0), Some(0)]);
    let placed = servers.place(&graph, None);
    let assessment = servers.assess(&graph, None, &placed);
    let warnings = assessment.warnings();
    assert_eq!(warnings.shortfalls, []);
    assert_eq!(warnings.crowded, []);
    assert_eq!(
        warnings.awaiting,
        [
            AwaitingMemory {
                node: node(ModelKind::Ingestor, "reader"),
                planned: PlannedMemory::Exactly(6_000 * MIB),
                basis: PlanBasis::Request,
            },
            AwaitingMemory {
                node: node(ModelKind::Relay, "incoming"),
                planned: PlannedMemory::Exactly(3_000 * MIB),
                basis: PlanBasis::Maximum,
            },
        ]
    );
}

#[test]
fn partitions_beyond_max_branches_are_named_by_the_change_that_brings_them() {
    let graph = shop_graph(&followed(3));
    let servers = ShopServers::with_room(&[Some(64 * MIB)]);
    let topology = reported_topics(&graph, nonzero!(5u32));
    let observed = |existing| servers.place_observed(&graph, existing, &topology);
    let placed = observed(None);
    let assessment = servers.assess(&graph, None, &placed);
    assert_eq!(
        assessment.crowded,
        [CrowdedParametrizer {
            parametrizer: named("by_tenant"),
            partitions: nonzero!(5u16),
            max_branches: nonzero!(3u64),
        }]
    );
    let again = servers.assess(&graph, Some(&placed), &observed(Some(&placed)));
    assert_eq!(again.crowded, []);
    assert_eq!(names(&again), Vec::<String>::new());
}

#[test]
fn a_unit_on_a_server_that_is_not_live_has_no_room_to_compare() {
    let graph = shop_graph(&forwarding("MEMORY REQUEST 2MiB"));
    let both = ShopServers::with_room(&[Some(0), Some(64 * MIB)]);
    let placed = both.place(&graph, None);
    assert_eq!(server_of(&placed, ModelKind::Junction, "forward"), "node-2");
    let mut alone = ShopServers::with_room(&[Some(0)]);
    alone.records = both.records.clone();
    let assessment = alone.assess(&graph, None, &placed);
    assert_eq!(
        assessment.servers.get(&server("node-2")),
        Some(&PlannedServerRoom::NotRead {
            reason: "the node is not live".to_string(),
        })
    );
    assert_eq!(assessment.warnings().shortfalls, []);
}

#[test]
fn what_a_schedule_holds_is_listed_with_its_servers() {
    let graph = shop_graph(&format!("{}{ARCHIVE}", forwarding("MEMORY REQUEST 2MiB")));
    let servers = ShopServers::with_room(&[Some(0), Some(64 * MIB)]);
    let placed = servers.place(&graph, None);
    let held = placed_memory(&placed, &servers.live).expect("every size can be read");
    let forward = single(ModelKind::Junction, "forward");
    let of_forward = held
        .plans
        .iter()
        .find(|plan| *plan.node() == forward.node)
        .expect("the junction has a plan");
    assert_eq!(
        of_forward.planned_on(&server("node-2")),
        PlannedMemory::Exactly(2 * MIB)
    );
    assert_eq!(
        of_forward.added_to(&server("node-2")),
        AddedUnits::default(),
        "what runs already is not added"
    );
    let planned = held.plans.iter().map(NodeMemoryPlan::planned);
    assert_eq!(
        planned.fold(PlannedMemory::NOTHING, PlannedMemory::plus),
        PlannedMemory::Exactly(9 * MIB),
        "the request, the archive's buffer, and a batch in each relay that is written"
    );
    assert_eq!(held.crowded, []);
    // Nothing writes the relay that the junction reads, so nothing is planned for it.
    assert_eq!(server_of(&placed, ModelKind::Relay, "incoming"), "node-1");
    assert_eq!(
        held.expected_servers(),
        BTreeMap::from([
            (server("node-1"), BTreeSet::new()),
            (server("node-2"), BTreeSet::new()),
        ]),
        "a server that runs a unit is expected to answer, whatever is planned there"
    );
}

/// No plan names the server that keeps a relay's rows as a replica, and it holds them all the same.
#[test]
fn a_schedule_names_the_servers_that_keep_a_replica_in_memory() {
    let graph = shop_graph(
        "CREATE RELAY incoming SCHEMA orders UNPARAMETRIZED;
         CREATE RELAY totals SCHEMA orders UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY \
         TIMESTAMP;
         CREATE DEDUPLICATOR first_seen FROM incoming DEDUPLICATE ON SCHEMA order_key INHERIT id
           MAX TIME 10m UNPARAMETRIZED
           TO totals INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;",
    );
    let servers = ShopServers::with_room(&[Some(64 * MIB), Some(64 * MIB), Some(64 * MIB)]);
    let totals = node(ModelKind::Relay, "totals");
    let expected = |replica_count: usize| {
        let placed = servers.schedule(&graph, replica_count, None, None);
        let memory = placed_memory(&placed, &servers.live).expect("every size can be read");
        let unit = placed.placement.of(&totals).single_unit();
        let owner = unit
            .execution_node()
            .expect("the relay has an owner")
            .clone();
        let planned = memory
            .plans
            .iter()
            .find(|plan| *plan.node() == totals)
            .expect("the relay has a plan");
        assert_eq!(Vec::from_iter(planned.servers()), [&owner]);
        for replica in memory.replicas.keys() {
            assert_ne!(*replica, owner, "the owner keeps no replica");
        }
        memory.expected_servers()
    };
    let without_replicas = expected(0);
    assert!(without_replicas.values().all(BTreeSet::is_empty));

    // The state of the deduplicator is copied to other servers too, into files.
    let with_replicas = expected(2);
    let kept = with_replicas.values().filter(|kept| !kept.is_empty());
    assert_eq!(
        Vec::from_iter(kept),
        [
            &BTreeSet::from([totals.clone()]),
            &BTreeSet::from([totals.clone()])
        ]
    );
    assert_eq!(
        Vec::from_iter(with_replicas.keys()),
        Vec::from_iter(&servers.live)
    );
}
