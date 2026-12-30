//! Tests of what a change adds to its servers, and of the servers it chooses by it.

use nervix_models::{ModelKind, PartitionTopology, Unit};

use super::*;
#[cfg(feature = "testing")]
use crate::registry::MemoryPlacement;
use crate::registry::{
    graph::ActiveGraph,
    memory_fixtures::{MIB, ShopServers, node, server_of, shop_graph, single},
    partition_epochs::PartitionEpochs,
    test_fixtures::named,
};

/// Orders pass a junction on their way from one relay to the next. `{request}` is the junction's.
fn forwarding(request: &str) -> String {
    format!(
        "CREATE RELAY incoming SCHEMA orders UNPARAMETRIZED;
         CREATE RELAY sent SCHEMA orders UNPARAMETRIZED;
         CREATE JUNCTION forward FROM incoming UNPARAMETRIZED {request}
           TO sent INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;"
    )
}

/// An input that feeds a relay of its own, with batches of up to `size`.
fn reader(name: &str, size: &str) -> String {
    format!(
        "CREATE RELAY {name}_orders SCHEMA orders UNPARAMETRIZED;
         CREATE KAFKA TOPIC INGESTOR {name} FROM broker TOPIC '{name}' OFFSET BY DOMAIN
           MODE NO ACK ON QUIESCE SUSPEND DECODE USING order_codec
           TO {name}_orders INHERIT ALL UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE {size};"
    )
}

fn plans(graph: &ActiveGraph) -> GraphMemory {
    let topology = PartitionTopology::default();
    let partitions = graph.parametrizer_partitions(&topology, None);
    GraphMemory::of_graph(graph, &partitions, &PartitionEpochs::default())
        .expect("every size can be read")
}

fn server(name: &str) -> ClusterNodeName {
    named(name)
}

fn fits() -> MemoryFit {
    MemoryFit {
        request: Some(RequestFit::Fits),
        planned: Some(PlannedFit::Fits),
    }
}

fn short(by: u64) -> MemoryFit {
    MemoryFit {
        request: Some(RequestFit::Short),
        planned: Some(PlannedFit::Short { by: Reverse(by) }),
    }
}

#[test]
fn a_server_fits_up_to_the_last_byte_of_its_room() {
    let servers = ShopServers::with_room(&[Some(2 * MIB), Some(2 * MIB - 1), None]);
    let plans = plans(&shop_graph(&forwarding("MEMORY REQUEST 2MiB")));
    let added = AddedMemory::new(&plans, None).expect("there is no schedule to read");
    let mut ledger = MemoryLedger::new(added, &servers.rooms);
    let forward = single(ModelKind::Junction, "forward");
    let units = std::slice::from_ref(&forward);

    let suitability = ledger.suitability(units);
    assert_eq!(suitability.of(&server("node-1")), fits());
    assert_eq!(suitability.of(&server("node-2")), short(1));
    assert_eq!(
        suitability.of(&server("node-3")),
        MemoryFit {
            request: Some(RequestFit::Unknown),
            planned: Some(PlannedFit::Unknown),
        },
        "a server without a reading may have the room or not"
    );
    assert_eq!(
        suitability.of(&server("node-4")),
        suitability.of(&server("node-3")),
        "a server nobody asked is as unknown as one that did not answer"
    );

    ledger.place(&forward, &server("node-1"));
    assert_eq!(
        ledger.suitability(units).of(&server("node-1")),
        short(2 * MIB),
        "what the change put there already counts against the room"
    );
}

#[test]
fn what_no_node_requests_is_weighed_by_the_most_it_can_hold() {
    let servers = ShopServers::with_room(&[Some(MIB), Some(MIB - 1)]);
    let plans = plans(&shop_graph(&forwarding("")));
    let added = AddedMemory::new(&plans, None).expect("there is no schedule to read");
    let ledger = MemoryLedger::new(added, &servers.rooms);
    let forward = [single(ModelKind::Junction, "forward")];
    let suitability = ledger.suitability(&forward);
    assert_eq!(
        suitability.of(&server("node-1")),
        MemoryFit {
            request: None,
            planned: Some(PlannedFit::Fits),
        }
    );
    assert_eq!(
        suitability.of(&server("node-2")),
        MemoryFit {
            request: None,
            planned: Some(PlannedFit::Short { by: Reverse(1) }),
        }
    );
    let nothing = [single(ModelKind::Relay, "incoming")];
    assert_eq!(
        ledger.suitability(&nothing).of(&server("node-2")),
        MemoryFit {
            request: None,
            planned: Some(PlannedFit::Fits),
        },
        "nothing writes the relay, so it needs no room"
    );
}

#[test]
fn room_ranks_before_no_reading_and_no_reading_before_no_room() {
    assert!(RequestFit::Fits > RequestFit::Unknown);
    assert!(RequestFit::Unknown > RequestFit::Short);
    let short = |by| PlannedFit::Short { by: Reverse(by) };
    assert!(PlannedFit::Fits > PlannedFit::Unknown);
    assert!(PlannedFit::Unknown > short(1));
    assert!(short(1) > short(2), "the smaller shortfall is preferred");
}

#[test]
fn a_unit_that_stays_adds_nothing_until_more_is_planned_for_it() {
    let servers = ShopServers::with_room(&[Some(64 * MIB), Some(64 * MIB)]);
    let base = servers.place(&shop_graph(&forwarding("MEMORY REQUEST 2MiB")), None);
    assert_eq!(server_of(&base, ModelKind::Junction, "forward"), "node-1");

    for (request, planned, adds_where_it_runs) in [
        ("MEMORY REQUEST 2MiB", 2 * MIB, false),
        ("MEMORY REQUEST 1MiB", MIB, false),
        ("MEMORY REQUEST 3MiB", 3 * MIB, true),
        ("", MIB, false),
    ] {
        let plans = plans(&shop_graph(&forwarding(request)));
        let added = AddedMemory::new(&plans, Some(&base)).expect("every size can be read");
        let unit = added
            .of_unit(&single(ModelKind::Junction, "forward"))
            .expect("one unit of the junction has a figure");
        assert_eq!(unit.planned, PlannedMemory::Exactly(planned), "'{request}'");
        assert_eq!(
            unit.adds_to(&server("node-1")),
            adds_where_it_runs,
            "'{request}'"
        );
        assert!(
            unit.adds_to(&server("node-2")),
            "no other server holds the unit: '{request}'"
        );
    }
}

#[test]
fn a_request_parts_a_node_from_what_it_reads_and_a_maximum_does_not() {
    let servers = ShopServers::with_room(&[Some(MIB), Some(64 * MIB)]);
    let place = |request: &str| servers.place(&shop_graph(&forwarding(request)), None);

    let calculated = place("");
    for (kind, name) in [
        (ModelKind::Relay, "incoming"),
        (ModelKind::Junction, "forward"),
        (ModelKind::Relay, "sent"),
    ] {
        assert_eq!(
            server_of(&calculated, kind, name),
            "node-1",
            "{name} stays with its neighbours, though the last of them no longer fits"
        );
    }

    let requested = place("MEMORY REQUEST 2MiB");
    assert_eq!(
        server_of(&requested, ModelKind::Relay, "incoming"),
        "node-1"
    );
    assert_eq!(
        server_of(&requested, ModelKind::Junction, "forward"),
        "node-2"
    );
    assert_eq!(
        server_of(&requested, ModelKind::Relay, "sent"),
        "node-2",
        "the relay it writes follows it"
    );
}

#[test]
fn a_request_that_fits_nowhere_leaves_a_node_with_what_it_reads() {
    let servers = ShopServers::with_room(&[Some(0), Some(2 * MIB - 1)]);
    let graph = shop_graph(&forwarding("MEMORY REQUEST 2MiB"));
    let placed = servers.place(&graph, None);
    assert_eq!(server_of(&placed, ModelKind::Junction, "forward"), "node-1");
}

#[test]
fn a_request_prefers_a_server_that_gave_no_reading_to_one_without_the_room() {
    let graph = shop_graph(&forwarding("MEMORY REQUEST 2MiB"));
    let placed = |rooms: &[Option<u64>]| {
        let placed = ShopServers::with_room(rooms).place(&graph, None);
        server_of(&placed, ModelKind::Junction, "forward")
    };
    assert_eq!(placed(&[Some(0), None, Some(0)]), "node-2");
    assert_eq!(placed(&[Some(0), None, Some(2 * MIB)]), "node-3");
    assert_eq!(
        placed(&[None, Some(2 * MIB)]),
        "node-2",
        "room that is known is worth the hop"
    );
}

#[test]
fn a_maximum_decides_only_between_servers_that_suit_a_node_alike() {
    let one = shop_graph(&reader("web", "1MiB"));
    let on = |rooms: &[Option<u64>], graph: &ActiveGraph, name: &str| {
        let placed = ShopServers::with_room(rooms).place(graph, None);
        server_of(&placed, ModelKind::Ingestor, name)
    };
    assert_eq!(on(&[Some(MIB), Some(MIB)], &one, "web"), "node-1");
    assert_eq!(on(&[Some(MIB - 1), Some(MIB)], &one, "web"), "node-2");
    assert_eq!(on(&[Some(0), None], &one, "web"), "node-2");
    assert_eq!(
        on(&[Some(0), Some(100), Some(99)], &one, "web"),
        "node-2",
        "where nothing fits, the server that lacks the least"
    );

    let two = shop_graph(&format!(
        "{}{}",
        reader("app", "1MiB"),
        reader("web", "1MiB")
    ));
    let rooms = [Some(0), Some(64 * MIB)];
    assert_eq!(on(&rooms, &two, "app"), "node-2");
    assert_eq!(
        on(&rooms, &two, "web"),
        "node-1",
        "independent inputs are still spread over the servers"
    );
}

/// Two junctions in a row, the first with a request of `first` and the second with one of 2 MiB.
fn in_a_row(first: &str) -> String {
    format!(
        "CREATE RELAY incoming SCHEMA orders UNPARAMETRIZED;
         CREATE RELAY between SCHEMA orders UNPARAMETRIZED;
         CREATE RELAY sent SCHEMA orders UNPARAMETRIZED;
         CREATE JUNCTION first FROM incoming UNPARAMETRIZED {first}
           TO between INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
         CREATE JUNCTION second FROM between UNPARAMETRIZED MEMORY REQUEST 2MiB
           TO sent INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;"
    )
}

#[test]
fn placement_rules_outrank_a_request() {
    let servers = ShopServers::with_room(&[Some(0), Some(64 * MIB)]);
    for (rule, server) in [
        ("", "node-2"),
        (
            "CREATE PLACEMENT home FOR second PREFER NODES WHERE node.name = 'node-1';",
            "node-1",
        ),
        (
            "CREATE PLACEMENT near FROM first TO second PREFER COLOCATION;",
            "node-1",
        ),
    ] {
        let placed = servers.place(&shop_graph(&format!("{}{rule}", in_a_row(""))), None);
        assert_eq!(server_of(&placed, ModelKind::Junction, "first"), "node-1");
        assert_eq!(
            server_of(&placed, ModelKind::Junction, "second"),
            server,
            "'{rule}'"
        );
    }
}

/// Both junctions request 2 MiB, and a rule keeps them on one server.
fn sharing_a_server() -> String {
    format!(
        "{} CREATE PLACEMENT together FROM first TO second REQUIRE COLOCATION;",
        in_a_row("MEMORY REQUEST 2MiB")
    )
}

#[test]
fn nodes_that_share_a_server_need_the_room_together() {
    let graph = shop_graph(&sharing_a_server());
    let on = |rooms: &[Option<u64>]| {
        let placed = ShopServers::with_room(rooms).place(&graph, None);
        let first = server_of(&placed, ModelKind::Junction, "first");
        assert_eq!(first, server_of(&placed, ModelKind::Junction, "second"));
        first
    };
    assert_eq!(on(&[Some(4 * MIB - 1), Some(4 * MIB)]), "node-2");
    assert_eq!(on(&[Some(4 * MIB), Some(4 * MIB)]), "node-1");
}

/// An endpoint that takes input on every server, and a node with a request of its own.
fn beside_an_endpoint(held_back: &str) -> String {
    format!(
        "CREATE RELAY posted SCHEMA orders UNPARAMETRIZED;
         CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
           ON QUIESCE BUFFER MAX SIZE {held_back} RESPOND IMMEDIATE DECODE USING order_codec
           TO posted INHERIT ALL UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 1MiB;
         {}",
        forwarding("MEMORY REQUEST 2MiB"),
    )
}

#[test]
fn a_node_that_every_server_runs_leaves_each_of_them_less_room() {
    let servers = ShopServers::with_room(&[Some(6 * MIB), Some(7 * MIB)]);
    let graph = shop_graph(&beside_an_endpoint("4MiB"));
    let plans = plans(&graph);
    let intake = single(ModelKind::Ingestor, "intake");
    let added = AddedMemory::new(&plans, None).expect("there is no schedule to read");
    assert_eq!(
        added.of_unit(&intake).map(|unit| unit.planned),
        Some(PlannedMemory::Exactly(5 * MIB)),
        "what it holds back and one batch"
    );
    let mut ledger = MemoryLedger::new(added, &servers.rooms);
    assert_eq!(
        ledger
            .suitability(std::slice::from_ref(&intake))
            .of(&server("node-1")),
        MemoryFit::default(),
        "no server is chosen for it"
    );
    for name in ["node-1", "node-2"] {
        ledger.settle(&intake, &server(name));
    }
    let forward = [single(ModelKind::Junction, "forward")];
    let suitability = ledger.suitability(&forward);
    assert_eq!(
        suitability.of(&server("node-1")),
        MemoryFit {
            request: Some(RequestFit::Fits),
            planned: Some(PlannedFit::Short { by: Reverse(MIB) }),
        },
        "the endpoint requests nothing, and all that is planned is a mebibyte too much"
    );
    assert_eq!(suitability.of(&server("node-2")), fits());

    let base = servers.place(&graph, None);
    let added = AddedMemory::new(&plans, Some(&base)).expect("every size can be read");
    let unchanged = added.of_unit(&intake).expect("the endpoint has a figure");
    let mut joined = servers.live.clone();
    joined.push(server("node-3"));
    for server in &joined {
        assert!(
            !unchanged.adds_to(server),
            "a server that joined runs it without the change"
        );
    }
}

#[test]
fn a_change_counts_what_its_earlier_steps_placed() {
    let servers = ShopServers::with_room(&[Some(3 * MIB), Some(2 * MIB)]);
    let first = shop_graph(&forwarding("MEMORY REQUEST 2MiB"));
    let after_first = servers.place(&first, None);
    assert_eq!(
        server_of(&after_first, ModelKind::Junction, "forward"),
        "node-1"
    );

    let both = shop_graph(&format!(
        "{} CREATE RELAY copied SCHEMA orders UNPARAMETRIZED;
         CREATE JUNCTION copy FROM incoming UNPARAMETRIZED MEMORY REQUEST 2MiB
           TO copied INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;",
        forwarding("MEMORY REQUEST 2MiB"),
    ));
    let second_step = servers.schedule(&both, 0, Some(&after_first), Some(servers.memory(None)));
    assert_eq!(
        server_of(&second_step, ModelKind::Junction, "forward"),
        "node-1"
    );
    assert_eq!(
        server_of(&second_step, ModelKind::Junction, "copy"),
        "node-2",
        "one change placed both, and the first left a mebibyte"
    );

    let another_change = servers.place(&both, Some(&after_first));
    assert_eq!(
        server_of(&another_change, ModelKind::Junction, "copy"),
        "node-1",
        "a new reading has what the junction of an earlier change holds"
    );
}

#[test]
fn a_partition_goes_where_its_share_fits() {
    let graph = shop_graph(
        "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 3
           EVICT LRU;
         CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY sent SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE JUNCTION forward FROM incoming PARAMETRIZED BY by_tenant MEMORY REQUEST 1MiB
           TO sent INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;",
    );
    // Partition 0 holds two of the three branches.
    let servers = ShopServers::with_room(&[Some(2 * MIB - 1), Some(2 * MIB)]);
    let placed = servers.place(&graph, None);
    let forward = placed.placement.of(&node(ModelKind::Junction, "forward"));
    let on = |partition| {
        let unit = &forward.units[&Unit::partition(partition)];
        unit.execution_node().map(ClusterNodeName::as_str)
    };
    assert_eq!(on(0), Some("node-2"));
    assert_eq!(on(1), Some("node-1"));
}

/// What a schedule decides, without the time or the order in which it was made.
fn places(scheduled: &ScheduledDomain) -> BTreeMap<NodeUnitRef, Vec<ClusterNodeName>> {
    let mut places = BTreeMap::new();
    for (unit, placed) in scheduled.placement.units() {
        places.insert(unit, placed.assigned_nodes.clone());
    }
    places
}

#[test]
fn a_new_graph_is_placed_as_before_where_every_server_has_the_room() {
    let every_shape = [
        forwarding("MEMORY REQUEST 2MiB"),
        format!("{}{}", reader("app", "1MiB"), reader("web", "9MiB")),
        sharing_a_server(),
        beside_an_endpoint("4MiB"),
        "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 5 MAX BRANCHES 12
           EVICT LRU;
         CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant
           WITH MATERIALIZED STATE LAST BY TIMESTAMP;
         CREATE RELAY sent SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE DEDUPLICATOR first_seen FROM incoming DEDUPLICATE ON SCHEMA order_key INHERIT id
           MAX TIME 10m PARAMETRIZED BY by_tenant MEMORY REQUEST 1MiB
           TO sent INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;"
            .to_string(),
    ];
    for statements in &every_shape {
        let graph = shop_graph(statements);
        for cluster in 1..=4 {
            let servers = ShopServers::with_room(&vec![Some(u64::MAX); cluster]);
            let unread = ShopServers::with_room(&vec![None; cluster]);
            for replicas in 0..=2 {
                let before = servers.schedule(&graph, replicas, None, None);
                let with_room =
                    servers.schedule(&graph, replicas, None, Some(servers.memory(None)));
                assert_eq!(places(&with_room), places(&before), "{statements}");
                let without_a_reading =
                    unread.schedule(&graph, replicas, None, Some(unread.memory(None)));
                assert_eq!(places(&without_a_reading), places(&before), "{statements}");
            }
        }
    }
}

#[cfg(feature = "testing")]
#[test]
fn the_random_test_scheduler_ignores_the_memory_of_the_servers() {
    let graph = shop_graph(&format!("{}{}", sharing_a_server(), reader("web", "1MiB")));
    let full = ShopServers::with_room(&[Some(0), Some(64 * MIB), Some(0)]);
    let schedule = |memory| {
        full.schedule_observed(
            &graph,
            1,
            None,
            memory,
            crate::registry::SchedulerMode::Random,
            &PartitionTopology::default(),
        )
    };
    let memory = MemoryPlacement {
        servers: full.memory(None),
        previewed: true,
    };
    assert_eq!(places(&schedule(Some(memory))), places(&schedule(None)));
}
