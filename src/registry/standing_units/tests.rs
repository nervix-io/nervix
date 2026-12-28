//! Tests of what stays where it runs while a change is placed around it.

use nervix_models::{ModelKind, PartitionTopology, ScheduledDomain, Unit};

use super::*;
use crate::registry::{
    memory_fixtures::{MIB, ShopServers, node, server_of, shop_graph, single},
    test_fixtures::named,
    uniform_records,
};

/// Orders pass a junction that asks for more room than the first server has.
const FORWARDING: &str = "
    CREATE RELAY incoming SCHEMA orders UNPARAMETRIZED;
    CREATE RELAY sent SCHEMA orders UNPARAMETRIZED;
    CREATE JUNCTION forward FROM incoming UNPARAMETRIZED MEMORY REQUEST 2MiB
      TO sent INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
";

/// Reads what `forward` writes.
const ARCHIVE: &str = "
    CREATE RELAY archived SCHEMA orders UNPARAMETRIZED;
    CREATE JUNCTION archive FROM sent UNPARAMETRIZED
      TO archived INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
";

fn server(name: &str) -> ClusterNodeName {
    named(name)
}

/// Two servers whose first is too full for `forward`.
fn first_is_full() -> ShopServers {
    ShopServers::with_room(&[Some(0), Some(64 * MIB)])
}

/// The same servers, once the first has the room again.
fn first_has_room() -> ShopServers {
    ShopServers::with_room(&[Some(64 * MIB), Some(64 * MIB)])
}

#[test]
fn a_new_reader_joins_what_it_reads_on_the_server_that_runs_it() {
    let base = first_is_full().place(&shop_graph(FORWARDING), None);
    assert_eq!(server_of(&base, ModelKind::Relay, "incoming"), "node-1");
    assert_eq!(server_of(&base, ModelKind::Relay, "sent"), "node-2");

    let changed = shop_graph(&format!("{FORWARDING}{ARCHIVE}"));
    let servers = first_has_room();
    let placed = servers.place(&changed, Some(&base));
    for (kind, name, expected) in [
        (ModelKind::Relay, "incoming", "node-1"),
        (ModelKind::Junction, "forward", "node-2"),
        (ModelKind::Relay, "sent", "node-2"),
        (ModelKind::Junction, "archive", "node-2"),
        (ModelKind::Relay, "archived", "node-2"),
    ] {
        assert_eq!(server_of(&placed, kind, name), expected, "{name}");
    }

    let as_if_nothing_ran = servers.schedule(&changed, 0, Some(&base), None);
    assert_eq!(
        server_of(&as_if_nothing_ran, ModelKind::Junction, "archive"),
        "node-1",
        "the plan for an empty cluster keeps all of them on the first server"
    );
}

#[test]
fn a_unit_whose_server_is_gone_is_placed_again() {
    let graph = shop_graph(FORWARDING);
    let base = first_is_full().place(&graph, None);
    let mut servers = first_has_room();
    servers.live.retain(|live| *live != server("node-2"));
    servers.candidates.remove(&server("node-2"));
    let placed = servers.place(&graph, Some(&base));
    for (kind, name) in [
        (ModelKind::Relay, "incoming"),
        (ModelKind::Junction, "forward"),
        (ModelKind::Relay, "sent"),
    ] {
        assert_eq!(server_of(&placed, kind, name), "node-1", "{name}");
    }
}

#[test]
fn a_unit_stays_on_a_server_that_takes_no_new_ones() {
    let base = first_is_full().place(&shop_graph(FORWARDING), None);
    let mut servers = first_has_room();
    servers.candidates.remove(&server("node-2"));
    let changed = shop_graph(&format!("{FORWARDING}{ARCHIVE}"));
    let placed = servers.place(&changed, Some(&base));
    assert_eq!(server_of(&placed, ModelKind::Junction, "forward"), "node-2");
    assert_eq!(server_of(&placed, ModelKind::Junction, "archive"), "node-1");
}

/// A rule that keeps `forward` and `archive` on one server.
const TOGETHER: &str = "
    CREATE PLACEMENT together FROM forward TO archive REQUIRE COLOCATION;
";

#[test]
fn a_new_member_joins_its_group_where_the_others_run() {
    let base = first_is_full().place(&shop_graph(FORWARDING), None);
    let changed = shop_graph(&format!("{FORWARDING}{ARCHIVE}{TOGETHER}"));
    let placed = first_has_room().place(&changed, Some(&base));
    assert_eq!(server_of(&placed, ModelKind::Junction, "forward"), "node-2");
    assert_eq!(server_of(&placed, ModelKind::Junction, "archive"), "node-2");
}

#[test]
fn a_group_moves_when_a_new_member_may_not_run_where_the_others_do() {
    let base = first_is_full().place(&shop_graph(FORWARDING), None);
    let changed = shop_graph(&format!(
        "{FORWARDING}{ARCHIVE}{TOGETHER}
         CREATE PLACEMENT vault FOR archive REQUIRE NODES WHERE node.name = 'node-1';"
    ));
    let placed = first_has_room().place(&changed, Some(&base));
    assert_eq!(server_of(&placed, ModelKind::Junction, "forward"), "node-1");
    assert_eq!(server_of(&placed, ModelKind::Junction, "archive"), "node-1");
}

#[test]
fn a_group_that_gains_a_member_leaves_a_server_that_takes_no_new_units() {
    let mut servers = first_has_room();
    servers.candidates.remove(&server("node-2"));
    let together = shop_graph(&format!("{FORWARDING}{ARCHIVE}{TOGETHER}"));
    for (what_runs, expected) in [
        (shop_graph(FORWARDING), "node-1"),
        (
            shop_graph(&format!("{FORWARDING}{ARCHIVE}{TOGETHER}")),
            "node-2",
        ),
    ] {
        let base = first_is_full().place(&what_runs, None);
        assert_eq!(server_of(&base, ModelKind::Junction, "forward"), "node-2");
        let placed = servers.place(&together, Some(&base));
        for name in ["forward", "archive"] {
            assert_eq!(
                server_of(&placed, ModelKind::Junction, name),
                expected,
                "{name}: only a new member needs a server that takes new units"
            );
        }
    }
}

#[test]
fn a_preview_names_the_same_destination_whatever_room_the_servers_have() {
    let at_first = ShopServers::with_room(&[Some(0), Some(64 * MIB), Some(64 * MIB)]);
    let base = at_first.place(&shop_graph(FORWARDING), None);
    assert_eq!(server_of(&base, ModelKind::Junction, "forward"), "node-2");
    let changed = shop_graph(&format!(
        "{FORWARDING}{ARCHIVE}{TOGETHER}
         CREATE PLACEMENT vault FOR archive REQUIRE NODES WHERE node.name != 'node-2';"
    ));

    let last_is_full = ShopServers::with_room(&[Some(64 * MIB), Some(64 * MIB), Some(0)]);
    let unread = ShopServers::with_room(&[None, None, None]);
    for servers in [&at_first, &last_is_full, &unread] {
        let previewed = servers.place(&changed, Some(&base));
        for name in ["forward", "archive"] {
            assert_eq!(
                server_of(&previewed, ModelKind::Junction, name),
                "node-1",
                "it follows what it reads"
            );
        }
    }

    let observed = |servers: &ShopServers| {
        let placed = servers.place_observed(&changed, Some(&base), &PartitionTopology::default());
        server_of(&placed, ModelKind::Junction, "forward")
    };
    assert_eq!(observed(&at_first), "node-3", "the first server is full");
    assert_eq!(observed(&last_is_full), "node-1");
}

#[test]
fn a_preview_names_the_same_server_for_an_instance_an_ingestor_gains() {
    let reading = |instances: u64| {
        shop_graph(&format!(
            "CREATE RELAY incoming SCHEMA orders UNPARAMETRIZED;
             CREATE KAFKA TOPIC INGESTOR reader FROM broker TOPIC 'orders' OFFSET BY CONSUMER GROUP
               'shop' START AT EARLIEST INSTANCES {instances} MODE NO ACK ON QUIESCE SUSPEND
               DECODE USING order_codec MEMORY REQUEST 2MiB
               TO incoming INHERIT ALL UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 1MiB;"
        ))
    };
    let instance = |placed: &ScheduledDomain, index: u64| {
        let unit = Unit::try_instance(index).expect("the test ingestor has few instances");
        let reader = NodeUnitRef::new(node(ModelKind::Ingestor, "reader"), unit);
        let server = placed
            .placement
            .unit(&reader)
            .and_then(ScheduledUnit::execution_node)
            .unwrap_or_else(|| panic!("instance {index} has a server"));
        server.as_str().to_string()
    };
    let roomy = ShopServers::with_room(&[Some(64 * MIB); 3]);
    let last_is_full = ShopServers::with_room(&[Some(64 * MIB), Some(64 * MIB), Some(0)]);
    let base = roomy.place(&reading(2), None);
    assert_eq!(instance(&base, 0), "node-1");
    assert_eq!(instance(&base, 1), "node-2");

    let changed = reading(3);
    for servers in [&roomy, &last_is_full] {
        let previewed = servers.place(&changed, Some(&base));
        assert_eq!(instance(&previewed, 0), "node-1", "it stays");
        assert_eq!(instance(&previewed, 1), "node-2", "it stays");
        assert_eq!(
            instance(&previewed, 2),
            "node-3",
            "the preview names where a part of the input goes"
        );
    }
    let observed =
        last_is_full.place_observed(&changed, Some(&base), &PartitionTopology::default());
    assert_ne!(instance(&observed, 2), "node-3", "no preview named it");
}

#[test]
fn a_rule_that_only_refuses_what_already_runs_moves_nothing_here() {
    let graph = shop_graph(&format!("{FORWARDING}{ARCHIVE}{TOGETHER}"));
    let base = first_is_full().place(&graph, None);
    assert_eq!(server_of(&base, ModelKind::Junction, "archive"), "node-2");
    let changed = shop_graph(&format!(
        "{FORWARDING}{ARCHIVE}{TOGETHER}
         CREATE PLACEMENT vault FOR archive REQUIRE NODES WHERE node.name = 'node-1';"
    ));
    let placed = first_has_room().place(&changed, Some(&base));
    assert_eq!(
        server_of(&placed, ModelKind::Junction, "archive"),
        "node-2",
        "the judgement of node rules reports it, and no planning moves a running unit for it"
    );
}

#[test]
fn a_group_whose_members_run_apart_is_placed_as_a_whole() {
    let apart = shop_graph(&format!("{FORWARDING}{ARCHIVE}"));
    let mut base = first_has_room().place(&apart, None);
    let moved = base
        .placement
        .unit_mut(&single(ModelKind::Junction, "archive"))
        .expect("the junction runs");
    moved.primary_node = Some(server("node-2"));
    moved.assigned_nodes = vec![server("node-2")];

    let changed = shop_graph(&format!("{FORWARDING}{ARCHIVE}{TOGETHER}"));
    let placed = first_has_room().place(&changed, Some(&base));
    assert_eq!(
        server_of(&placed, ModelKind::Junction, "forward"),
        server_of(&placed, ModelKind::Junction, "archive")
    );
}

#[test]
fn a_unit_keeps_its_live_copies_and_takes_the_best_servers_for_those_it_lacks() {
    let graph = shop_graph(
        "CREATE RELAY incoming SCHEMA orders UNPARAMETRIZED;
         CREATE RELAY fresh SCHEMA orders UNPARAMETRIZED;
         CREATE DEDUPLICATOR first_seen FROM incoming DEDUPLICATE ON SCHEMA order_key INHERIT id
           MAX TIME 10m UNPARAMETRIZED TO fresh INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;",
    );
    let first_seen = single(ModelKind::Deduplicator, "first_seen");
    let mut base = ShopServers::with_room(&[Some(MIB); 4]).schedule(&graph, 1, None, None);
    let runs = base
        .placement
        .unit_mut(&first_seen)
        .expect("the deduplicator runs");
    runs.primary_node = Some(server("node-3"));
    runs.assigned_nodes = vec![server("node-3"), server("node-2")];

    let groups = UnitPlacementGroups {
        groups: Vec::new(),
        by_member: BTreeMap::new(),
    };
    let assigned = |live: &[&str], slots: usize| {
        let live = live.iter().map(|name| server(name)).collect::<Vec<_>>();
        let standing = StandingUnits::decide(
            Some(&base.placement),
            &live,
            &uniform_records(&live),
            &groups,
            &NodeRules::default(),
            &NodeRuleMatches::default(),
        );
        let owner = standing.owner(&first_seen)?.clone();
        let ranked = [server("node-1"), server("node-3"), server("node-4")];
        Some(standing.assignment(&first_seen, &owner, &ranked, slots))
    };
    let on = |names: &[&str]| Some(names.iter().map(|name| server(name)).collect::<Vec<_>>());
    let all = ["node-1", "node-2", "node-3", "node-4"];
    assert_eq!(assigned(&all, 2), on(&["node-3", "node-2"]));
    assert_eq!(
        assigned(&all, 1),
        on(&["node-3", "node-2"]),
        "a copy it has is not taken from it"
    );
    assert_eq!(assigned(&all, 3), on(&["node-3", "node-2", "node-1"]));
    assert_eq!(
        assigned(&["node-1", "node-3", "node-4"], 2),
        on(&["node-3", "node-1"]),
        "the server of its copy is gone"
    );
    assert_eq!(
        assigned(&["node-1", "node-2", "node-4"], 2),
        None,
        "its owner is gone, and the unit is placed again"
    );
}

#[test]
fn every_partition_stays_on_its_own_server() {
    let statements = |request: &str| {
        format!(
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 3 MAX BRANCHES 3
               EVICT LRU;
             CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
             CREATE RELAY sent SCHEMA orders PARAMETRIZED BY by_tenant;
             CREATE JUNCTION forward FROM incoming PARAMETRIZED BY by_tenant {request}
               TO sent INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;"
        )
    };
    let servers = ShopServers::with_room(&[Some(64 * MIB); 3]);
    let base = servers.place(&shop_graph(&statements("")), None);
    let full = ShopServers::with_room(&[Some(0), Some(0), Some(64 * MIB)]);
    let raised = full.place(&shop_graph(&statements("MEMORY REQUEST 9MiB")), Some(&base));
    let forward = node(ModelKind::Junction, "forward");
    for partition in 0..3 {
        let unit = Unit::partition(partition);
        assert_eq!(
            raised.placement.of(&forward).units[&unit].execution_node(),
            base.placement.of(&forward).units[&unit].execution_node(),
            "memory moves no partition that runs"
        );
    }
}
