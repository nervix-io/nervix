use std::collections::{BTreeMap, BTreeSet};

use meticulous::OptionExt as _;
use nervix_models::{
    ClusterNodeName, ModelKind, ModelName, NodeRef, NodeSchedule, NodeUnitRef, ScheduledDomain,
    SchemaFingerprint, Unit,
};

use super::RecordCarriers;
use crate::registry::test_fixtures::{example_graph_models, named};

/// `source` writes `incoming`. Every case adds the graph nodes its records can reach.
const GRAPH: &str = "
    CREATE UNPACED DOMAIN carried;
    CREATE SCHEMA rec ( k STRING, v I64 );
    CREATE SCHEMA rec_key ( k STRING );
    CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
    CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
    CREATE VHOST edge carried.example.com;
    CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
    CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY between SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY elsewhere SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
    CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB
      RESPOND IMMEDIATE DECODE USING rec_codec
      TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
";

/// The graph nodes behind `source`, each on the cluster node it runs on, and the graph nodes each
/// cluster node is asked to deliver the rows of.
struct Case {
    case: &'static str,
    nodes: &'static str,
    runs_on: &'static [(&'static str, &'static str)],
    asked: &'static [(&'static str, &'static [(ModelKind, &'static str)])],
}

/// Every node of the graph on `source-node`, apart from those `runs_on` names.
fn placed(case: &str, nodes: &str, runs_on: &[(&str, &str)]) -> ScheduledDomain {
    let (domain, models) = example_graph_models(case, &format!("{GRAPH}{nodes}"));
    let runs_on = runs_on.iter().copied().collect::<BTreeMap<_, _>>();
    let mut scheduled = Vec::new();
    for model in models {
        let name = model.node_ref().identifier;
        let cluster_node = match runs_on.get(name.as_str()) {
            Some(cluster_node) => *cluster_node,
            None => "source-node",
        };
        let cluster_node = named::<ClusterNodeName>(cluster_node);
        scheduled.push(
            NodeSchedule::new(model, SchemaFingerprint::from_digest([0; 32]))
                .placed_on(Some(cluster_node.clone()), vec![cluster_node]),
        );
    }
    ScheduledDomain::new(domain, scheduled, Vec::new())
}

fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(kind, named::<ModelName>(name))
}

fn carriers_of_source(running: &ScheduledDomain) -> RecordCarriers {
    RecordCarriers::of(
        running,
        &BTreeSet::from([node(ModelKind::Ingestor, "source")]),
    )
}

fn expected(asked: &[(&str, &[(ModelKind, &str)])]) -> RecordCarriers {
    let mut graph_nodes = BTreeMap::new();
    for (cluster_node, delivers) in asked {
        let mut nodes = BTreeSet::new();
        for (kind, name) in *delivers {
            nodes.insert(node(*kind, name));
        }
        graph_nodes.insert(named::<ClusterNodeName>(cluster_node), nodes);
    }
    RecordCarriers { graph_nodes }
}

#[test]
fn a_hold_asks_exactly_the_cluster_nodes_that_can_hold_its_ingestors_records() {
    for Case {
        case,
        nodes,
        runs_on,
        asked,
    } in [
        Case {
            case: "a chain of junctions up to an emitter, beside one the records cannot reach",
            nodes: "CREATE JUNCTION first FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
                      UNPARAMETRIZED TO between INHERIT ALL FLUSH IMMEDIATE;
                    CREATE JUNCTION second FROM between UNPARAMETRIZED
                      TO result INHERIT ALL FLUSH EACH 10m MAX BATCH SIZE 1MiB;
                    CREATE CLIENT CONSUMER EMITTER out FROM result TO SCHEMA rec
                      MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
                      INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB
                      FLUSH EACH 10m MAX BATCH SIZE 1MiB;
                    CREATE JUNCTION beside FROM elsewhere UNPARAMETRIZED
                      TO aside INHERIT ALL FLUSH IMMEDIATE;",
            runs_on: &[
                ("first", "node-1"),
                ("second", "node-2"),
                ("out", "node-3"),
                ("beside", "node-4"),
            ],
            asked: &[
                (
                    "node-1",
                    &[
                        (ModelKind::Junction, "first"),
                        (ModelKind::Relay, "incoming"),
                    ],
                ),
                (
                    "node-2",
                    &[
                        (ModelKind::Junction, "second"),
                        (ModelKind::Relay, "between"),
                    ],
                ),
                (
                    "node-3",
                    &[(ModelKind::Emitter, "out"), (ModelKind::Relay, "result")],
                ),
            ],
        },
        Case {
            case: "the relay answers for a row as it hands it to a DETACHED node",
            nodes: "CREATE JUNCTION first FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
                      DETACHED UNPARAMETRIZED TO between INHERIT ALL FLUSH IMMEDIATE;
                    CREATE JUNCTION second FROM between UNPARAMETRIZED
                      TO result INHERIT ALL FLUSH IMMEDIATE;",
            runs_on: &[("first", "node-1"), ("second", "node-2")],
            asked: &[],
        },
        Case {
            case: "a window answers for each row itself, and its results are new rows",
            nodes: "CREATE WINDOW PROCESSOR totals FROM incoming
                      WIDTH 4 MESSAGES STEP 4 MESSAGES UNPARAMETRIZED
                      TO between SET k = FIRST(input.k), v = SUM(input.v);
                    CREATE JUNCTION second FROM between UNPARAMETRIZED
                      TO result INHERIT ALL FLUSH IMMEDIATE;",
            runs_on: &[("totals", "node-1"), ("second", "node-2")],
            asked: &[(
                "node-1",
                &[
                    (ModelKind::WindowProcessor, "totals"),
                    (ModelKind::Relay, "incoming"),
                ],
            )],
        },
        Case {
            case: "a record an error arm sends is a new row",
            nodes: "CREATE JUNCTION first FROM incoming UNPARAMETRIZED
                      TO between INHERIT ALL FLUSH IMMEDIATE
                      ON ANY ERROR SEND TO aside SET k = input.k, v = input.v;
                    CREATE JUNCTION repair FROM aside UNPARAMETRIZED
                      TO result INHERIT ALL FLUSH IMMEDIATE;",
            runs_on: &[("first", "node-1"), ("repair", "node-2")],
            asked: &[(
                "node-1",
                &[
                    (ModelKind::Junction, "first"),
                    (ModelKind::Relay, "incoming"),
                ],
            )],
        },
        Case {
            case: "a correlation timeout sends the record on with its acknowledgement",
            nodes: "CREATE CORRELATOR pairs LEFT FROM incoming RIGHT FROM elsewhere
                      CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k MATCH EARLIEST \
                    MAX TIME 30s
                      ON CORRELATION TIMEOUT SEND TO aside, DROP UNPARAMETRIZED
                      TO between SET k = left.k, v = right.v FLUSH IMMEDIATE;
                    CREATE JUNCTION alone FROM aside UNPARAMETRIZED
                      TO result INHERIT ALL FLUSH IMMEDIATE;",
            runs_on: &[("pairs", "node-1"), ("alone", "node-2")],
            asked: &[
                (
                    "node-1",
                    &[
                        (ModelKind::Correlator, "pairs"),
                        (ModelKind::Relay, "incoming"),
                    ],
                ),
                (
                    "node-2",
                    &[(ModelKind::Junction, "alone"), (ModelKind::Relay, "aside")],
                ),
            ],
        },
        Case {
            case: "a correlation timeout sends on the records of its own side alone",
            nodes: "CREATE CORRELATOR pairs LEFT FROM elsewhere RIGHT FROM incoming
                      CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k MATCH EARLIEST \
                    MAX TIME 30s
                      ON CORRELATION TIMEOUT SEND TO aside, DROP UNPARAMETRIZED
                      TO between SET k = left.k, v = right.v FLUSH IMMEDIATE;
                    CREATE JUNCTION alone FROM aside UNPARAMETRIZED
                      TO result INHERIT ALL FLUSH IMMEDIATE;",
            runs_on: &[("pairs", "node-1"), ("alone", "node-2")],
            asked: &[(
                "node-1",
                &[
                    (ModelKind::Correlator, "pairs"),
                    (ModelKind::Relay, "incoming"),
                ],
            )],
        },
        Case {
            case: "a node that reads other relays too delivers those the records come through",
            nodes: "CREATE JUNCTION first FROM incoming, elsewhere UNPARAMETRIZED
                      TO between INHERIT ALL FLUSH IMMEDIATE;",
            runs_on: &[("first", "node-1")],
            asked: &[(
                "node-1",
                &[
                    (ModelKind::Junction, "first"),
                    (ModelKind::Relay, "incoming"),
                ],
            )],
        },
    ] {
        let running = placed(case, nodes, runs_on);

        assert_eq!(carriers_of_source(&running), expected(asked), "{case}");
    }
}

#[test]
fn every_cluster_node_that_runs_a_unit_of_a_holder_is_asked() {
    let mut running = placed(
        "units",
        "CREATE JUNCTION first FROM incoming UNPARAMETRIZED
           TO between INHERIT ALL FLUSH IMMEDIATE;",
        &[],
    );
    let first = node(ModelKind::Junction, "first");
    let single = NodeUnitRef::new(first.clone(), Unit::SINGLE);
    let placed = running.placement.unit_mut(&single);
    let placed = placed
        .assured("an unparametrized junction is scheduled as one unit")
        .clone();
    running.placement.remove_unit(&single);
    for (partition, cluster_node) in [(0, "node-1"), (1, "node-2")] {
        let mut unit = placed.clone();
        unit.primary_node = Some(named(cluster_node));
        unit.assigned_nodes = vec![named(cluster_node)];
        running.placement.place_unit(
            &NodeUnitRef::new(first.clone(), Unit::partition(partition)),
            unit,
        );
    }

    let delivers: &[(ModelKind, &str)] = &[
        (ModelKind::Junction, "first"),
        (ModelKind::Relay, "incoming"),
    ];
    assert_eq!(
        carriers_of_source(&running),
        expected(&[("node-1", delivers), ("node-2", delivers)])
    );
}

#[test]
fn a_hold_without_an_ingestor_asks_no_cluster_node() {
    let running = placed(
        "no ingestor",
        "CREATE JUNCTION first FROM incoming UNPARAMETRIZED
           TO between INHERIT ALL FLUSH IMMEDIATE;",
        &[("first", "node-1")],
    );

    assert_eq!(
        RecordCarriers::of(&running, &BTreeSet::new()),
        RecordCarriers::default()
    );
}

/// What a hold covers and which relays it closes, and where its drain can find work.
struct DrainCase {
    case: &'static str,
    held: &'static [(ModelKind, &'static str)],
    closed: &'static [&'static str],
    asked: &'static [(&'static str, &'static [(ModelKind, &'static str)])],
}

#[test]
fn a_drain_finds_work_wherever_its_hold_left_any() {
    let running = placed(
        "drained",
        "CREATE JUNCTION first FROM incoming UNPARAMETRIZED
           TO between INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION second FROM between, elsewhere UNPARAMETRIZED
           TO result INHERIT ALL FLUSH IMMEDIATE;",
        &[
            ("first", "node-1"),
            ("second", "node-2"),
            ("between", "node-3"),
        ],
    );
    for DrainCase {
        case,
        held,
        closed,
        asked,
    } in [
        DrainCase {
            case: "an ingestor's own work, and its records wherever they are",
            held: &[(ModelKind::Ingestor, "source")],
            closed: &[],
            asked: &[
                ("source-node", &[(ModelKind::Ingestor, "source")]),
                (
                    "node-1",
                    &[
                        (ModelKind::Junction, "first"),
                        (ModelKind::Relay, "incoming"),
                    ],
                ),
                (
                    "node-2",
                    &[
                        (ModelKind::Junction, "second"),
                        (ModelKind::Relay, "between"),
                    ],
                ),
            ],
        },
        DrainCase {
            case: "a processor's own work",
            held: &[(ModelKind::Junction, "second")],
            closed: &[],
            asked: &[("node-2", &[(ModelKind::Junction, "second")])],
        },
        DrainCase {
            case: "the batches of a closed relay, there and where they are read",
            held: &[],
            closed: &["between"],
            asked: &[
                ("node-3", &[(ModelKind::Relay, "between")]),
                (
                    "node-2",
                    &[
                        (ModelKind::Junction, "second"),
                        (ModelKind::Relay, "between"),
                    ],
                ),
            ],
        },
        DrainCase {
            case: "a hold of nothing",
            held: &[],
            closed: &[],
            asked: &[],
        },
    ] {
        let mut units = BTreeSet::new();
        for (kind, name) in held {
            units.insert(node(*kind, name));
        }
        let closed = closed.iter().map(|relay| named(relay)).collect();

        let carriers = RecordCarriers::of_drained_work(&running, &units, &closed);

        let expected = expected(asked);
        assert_eq!(carriers, expected, "{case}");
        for cluster_node in ["source-node", "node-1", "node-2", "node-3", "node-4"] {
            let cluster_node = named::<ClusterNodeName>(cluster_node);
            assert_eq!(
                carriers.on(&cluster_node),
                expected.graph_nodes.get(&cluster_node),
                "{case}: {cluster_node}"
            );
        }
    }
}
