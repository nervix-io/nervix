use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::Entropy;
use nervix_models::{
    AckMode, ClusterNodeName, CreateGenerator, DomainSchedule, EntityGateTargets, Model, ModelKind,
    ModelName, NodeParametrization, NodeRef, NodeSchedule, NodeUnitRef, PlacementGroup,
    ProcessorOutputs, RelayName, ScheduledDomain, ScheduledNode, SchemaFingerprint, Unit,
};
use nonzero_ext::nonzero;

use super::{EntityHoldDrain, EntityHoldOrder, EntityHoldPhase, HeldRows, MovedIngestorTurn};
use crate::registry::{
    EntityGatePlan,
    test_fixtures::{
        arms_sending_to, example_graph_models, ingestor, junction, named, relay, single_units,
    },
};

/// Every shape below adds its nodes to these relays. `reader` reads `aside`, and every change
/// below affects it.
const BASE: &str = "
    CREATE UNPACED DOMAIN holds;
    CREATE SCHEMA rec ( k STRING, v I64 );
    CREATE SCHEMA rec_key ( k STRING );
    CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
    CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
    CREATE VHOST edge holds.example.com;
    CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
    CREATE RELAY input SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY second_input SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY elsewhere SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY middle SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY sampled SCHEMA rec UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE JUNCTION reader FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
";

/// A node no change below affects, which writes into the relay `reader` reads.
const KEPT: &str =
    "CREATE JUNCTION kept FROM elsewhere UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;";

const SOURCE: &str = "CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK ON QUIESCE \
                      BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec TO input \
                      INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;";

const SYNTH: &str = "CREATE GENERATOR synth USING MATERIALIZED STATE sampled EACH 1s \
                     UNPARAMETRIZED TO aside SET k = relay_state.sampled.k, v = \
                     relay_state.sampled.v FLUSH IMMEDIATE;";

fn scheduled(domain: nervix_models::DomainName, models: Vec<Model>) -> DomainSchedule {
    DomainSchedule::new(
        domain,
        models
            .into_iter()
            .map(|model| ScheduledNode::new(model, SchemaFingerprint::from_digest([0; 32]))),
        Vec::new(),
    )
}

fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(kind, named::<ModelName>(name))
}

/// What an alteration that affects `affected` and `reader` holds, and the order it closes it in,
/// in a domain that runs `nodes`.
struct Hold {
    relays: Vec<RelayName>,
    order: EntityHoldOrder,
}

fn hold(case: &str, nodes: &str, affected: &[NodeRef]) -> Hold {
    let (domain, models) = example_graph_models(case, &format!("{BASE}{nodes}"));
    let running = scheduled_domain(domain, models);
    let mut affected = affected.to_vec();
    affected.push(node(ModelKind::Junction, "reader"));
    let plan =
        EntityGatePlan::for_model_change(Some(&running.schedule), affected.clone(), affected);
    Hold {
        relays: plan.relays().to_vec(),
        order: plan.hold_order(Some(&running)),
    }
}

fn relays(names: &[&str]) -> Vec<RelayName> {
    names.iter().map(|name| named(name)).collect()
}

fn phase(closes: &[&str], drains: &[NodeRef]) -> EntityHoldPhase {
    EntityHoldPhase {
        relays: relays(closes),
        targets: EntityGateTargets::Entities(drains.to_vec()),
        drain: drain_of(drains),
    }
}

/// The domain `models` make up, its units placed on no node.
fn scheduled_domain(domain: nervix_models::DomainName, models: Vec<Model>) -> ScheduledDomain {
    grouped_domain(domain, models, Vec::new())
}

/// The domain `models` make up, its units placed on no node, with `placement_groups`.
/// The units each of `nodes` declares as `schedule` runs it: the generated ingestor's is an
/// instance, every other generated node's the single unit.
fn units_declared_in(schedule: &DomainSchedule, nodes: &[NodeRef]) -> Vec<NodeUnitRef> {
    let mut units = Vec::new();
    for node in nodes {
        let scheduled = schedule.nodes.get(node);
        let scheduled = scheduled.assured("the test asks only for generated nodes");
        for unit in scheduled.declared_units() {
            units.push(NodeUnitRef::new(node.clone(), unit));
        }
    }
    units
}

fn grouped_domain(
    domain: nervix_models::DomainName,
    models: Vec<Model>,
    placement_groups: Vec<PlacementGroup>,
) -> ScheduledDomain {
    ScheduledDomain::new(
        domain,
        models
            .into_iter()
            .map(|model| NodeSchedule::new(model, SchemaFingerprint::from_digest([0; 32]))),
        placement_groups,
    )
}

/// What a planned move of the single units of `moved` and of `reader` holds, and the order it
/// closes it in, in a domain that runs `nodes`.
fn move_hold(case: &str, nodes: &str, moved: &[NodeRef]) -> Hold {
    let (domain, models) = example_graph_models(case, &format!("{BASE}{nodes}"));
    let domain = scheduled_domain(domain, models);
    let mut moved = moved.to_vec();
    moved.push(node(ModelKind::Junction, "reader"));
    let plan =
        EntityGatePlan::for_ownership_handoff(Some(&domain), Some(&domain), single_units(&moved));
    Hold {
        relays: plan.relays().to_vec(),
        order: plan.hold_order(Some(&domain)),
    }
}

fn move_phase(closes: &[&str], drains: &[NodeRef]) -> EntityHoldPhase {
    EntityHoldPhase {
        relays: relays(closes),
        targets: EntityGateTargets::Units(single_units(drains)),
        drain: drain_of(drains),
    }
}

/// The phase in which the moved ingestors `sources` only hand on what they read.
fn hand_on_phase(sources: &[NodeRef]) -> EntityHoldPhase {
    EntityHoldPhase {
        drain: EntityHoldDrain::HandedOn,
        ..move_phase(&[], sources)
    }
}

/// The phase of a move that closes `closes` for the moved `readers` and waits until they are empty.
fn emptying_phase(closes: &[&str], readers: &[NodeRef]) -> EntityHoldPhase {
    EntityHoldPhase {
        drain: EntityHoldDrain::RelaysEmptied,
        ..move_phase(closes, readers)
    }
}

/// What a phase that drains `nodes` waits for, unless its ingestors only hand on what they read.
fn drain_of(nodes: &[NodeRef]) -> EntityHoldDrain {
    if nodes.iter().any(|node| node.kind == ModelKind::Ingestor) {
        EntityHoldDrain::Acknowledged
    } else {
        EntityHoldDrain::Emptied
    }
}

#[test]
fn a_hold_closes_everything_at_once_when_no_affected_node_delivers_into_it() {
    let changed = node(ModelKind::Junction, "changed");

    let hold = hold(
        "apart",
        "CREATE JUNCTION changed FROM input UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;",
        &[changed],
    );

    assert_eq!(hold.relays, relays(&["input"]));
    assert_eq!(hold.order, EntityHoldOrder::default());
}

#[test]
fn a_relay_another_node_writes_into_closes_once_the_changed_node_has_drained_however_it_writes() {
    struct Case {
        way: &'static str,
        kind: ModelKind,
        changed: &'static str,
        closes: &'static [&'static str],
    }

    for case in [
        Case {
            way: "a route",
            kind: ModelKind::Junction,
            changed: "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                        TO aside INHERIT ALL FLUSH IMMEDIATE;",
            closes: &["input"],
        },
        Case {
            way: "a route's error arm",
            kind: ModelKind::Junction,
            changed: "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                        TO other INHERIT ALL FLUSH IMMEDIATE
                        ON ANY ERROR SEND TO aside SET k = input.k, v = input.v;",
            closes: &["input"],
        },
        Case {
            way: "the node's own error arm",
            kind: ModelKind::Junction,
            changed: "CREATE JUNCTION changed FROM input FILTER WHERE 10 / input.v > 0
                        UNPARAMETRIZED
                        ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v
                        TO other INHERIT ALL FLUSH IMMEDIATE;",
            closes: &["input"],
        },
        Case {
            way: "an emitter's error arm",
            kind: ModelKind::Emitter,
            changed: "CREATE CLIENT CONSUMER EMITTER changed FROM input TO SCHEMA rec
                        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
                        INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE
                        ON REJECTED ERROR SEND TO aside SET k = input.k, v = input.v;",
            closes: &["input"],
        },
        Case {
            way: "a correlation timeout",
            kind: ModelKind::Correlator,
            changed: "CREATE CORRELATOR changed LEFT FROM input RIGHT FROM second_input
                        CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k
                        MATCH EARLIEST MAX TIME 30s
                        ON CORRELATION TIMEOUT SEND TO aside, DROP UNPARAMETRIZED
                        TO other SET k = left.k, v = right.v FLUSH IMMEDIATE;",
            closes: &["input", "second_input"],
        },
    ] {
        let changed = node(case.kind, "changed");

        let hold = hold(
            case.way,
            &format!("{KEPT}{}", case.changed),
            std::slice::from_ref(&changed),
        );

        let mut held = vec!["aside"];
        held.extend(case.closes);
        assert_eq!(hold.relays, relays(&held), "{}", case.way);
        assert_eq!(
            hold.order.phases(),
            [phase(case.closes, &[changed])],
            "{}: what the changed node holds leaves it while `aside` is still open",
            case.way
        );
    }
}

#[test]
fn relays_close_upstream_first_whatever_the_nodes_between_them_are_called() {
    let first = node(ModelKind::Junction, "z_first");
    let second = node(ModelKind::Junction, "a_second");
    let beside = node(ModelKind::Junction, "beside");

    let hold = hold(
        "chain",
        &format!(
            "{KEPT}
             CREATE JUNCTION z_first FROM input UNPARAMETRIZED
               TO middle INHERIT ALL FLUSH IMMEDIATE;
             CREATE JUNCTION a_second FROM middle UNPARAMETRIZED
               TO aside INHERIT ALL FLUSH IMMEDIATE;
             CREATE JUNCTION beside FROM second_input UNPARAMETRIZED
               TO aside INHERIT ALL FLUSH IMMEDIATE;"
        ),
        &[first.clone(), second.clone(), beside.clone()],
    );

    assert_eq!(
        hold.relays,
        relays(&["aside", "input", "middle", "second_input"]),
        "the relay only `z_first` writes into closes too, so `a_second` can drain before `aside` \
         closes"
    );
    assert_eq!(
        hold.order.phases(),
        [
            phase(&["input", "second_input"], &[beside, first]),
            phase(&["middle"], &[second]),
        ]
    );
}

#[test]
fn rows_that_travel_through_a_node_the_change_leaves_alone_still_reach_the_hold() {
    let changed = node(ModelKind::Junction, "changed");

    let hold = hold(
        "through",
        "CREATE JUNCTION changed FROM input UNPARAMETRIZED TO middle INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION between FROM middle UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;",
        std::slice::from_ref(&changed),
    );

    assert_eq!(hold.relays, relays(&["aside", "input"]));
    assert_eq!(hold.order.phases(), [phase(&["input"], &[changed])]);
}

#[test]
fn ingestors_drain_before_any_relay_closes() {
    let source = node(ModelKind::Ingestor, "source");
    let changed = node(ModelKind::Junction, "changed");
    let nodes = format!(
        "{KEPT}{SOURCE}
         CREATE JUNCTION changed FROM input UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;"
    );

    let both = hold("source", &nodes, &[source.clone(), changed.clone()]);
    assert_eq!(both.relays, relays(&["aside", "input"]));
    assert_eq!(
        both.order.phases(),
        [
            phase(&[], std::slice::from_ref(&source)),
            phase(&["input"], &[changed]),
        ]
    );

    let source_alone = hold("source alone", &nodes, std::slice::from_ref(&source));
    assert_eq!(source_alone.relays, relays(&["aside"]));
    assert_eq!(
        source_alone.order.phases(),
        [phase(&[], std::slice::from_ref(&source))]
    );

    let (domain, models) = example_graph_models("nothing held", &format!("{BASE}{SOURCE}"));
    let affected = [source];
    let running = scheduled_domain(domain, models);
    let plan = EntityGatePlan::for_model_change(
        Some(&running.schedule),
        affected.clone(),
        affected.clone(),
    );
    assert!(plan.relays().is_empty());
    assert_eq!(
        plan.hold_order(Some(&running)),
        EntityHoldOrder::default(),
        "a hold that closes no relay suspends its ingestors at once"
    );
}

#[test]
fn without_the_schedule_the_domain_runs_a_hold_closes_everything_at_once() {
    let plan = EntityGatePlan::from_commit_plan(nervix_models::TransactionEntityGatePlan {
        targets: EntityGateTargets::Entities(vec![node(ModelKind::Junction, "changed")]),
        relays: relays(&["input"]),
    });

    assert_eq!(plan.hold_order(None), EntityHoldOrder::default());
}

#[test]
fn a_generator_drains_once_the_relay_it_samples_is_closed() {
    let synth = node(ModelKind::Generator, "synth");
    let feeder = node(ModelKind::Junction, "feeder");

    let alone = hold(
        "generator",
        &format!("{KEPT}{SYNTH}"),
        std::slice::from_ref(&synth),
    );
    assert_eq!(alone.relays, relays(&["aside", "sampled"]));
    assert_eq!(
        alone.order.phases(),
        [phase(&["sampled"], std::slice::from_ref(&synth))]
    );

    let fed = hold(
        "fed generator",
        &format!(
            "{KEPT}{SYNTH}
             CREATE JUNCTION feeder FROM input UNPARAMETRIZED
               TO sampled INHERIT ALL FLUSH IMMEDIATE;"
        ),
        &[synth.clone(), feeder.clone()],
    );
    assert_eq!(fed.relays, relays(&["aside", "input", "sampled"]));
    assert_eq!(
        fed.order.phases(),
        [phase(&["input"], &[feeder]), phase(&["sampled"], &[synth])]
    );
}

#[test]
fn a_move_closes_everything_at_once_when_no_moved_node_delivers_into_its_hold() {
    let changed = node(ModelKind::Junction, "changed");

    let hold = move_hold(
        "apart",
        "CREATE JUNCTION changed FROM input UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;",
        &[changed],
    );

    assert_eq!(
        hold.relays,
        relays(&["input"]),
        "only the moved `changed` writes into `aside`, so it stays open"
    );
    assert_eq!(hold.order, EntityHoldOrder::default());
}

/// A node the move leaves alone writes into `aside`, so the move holds it. The moved `changed`
/// drains first, whichever way it writes into `aside`, and `aside` closes with the whole hold, since
/// only `reader` reads it and the whole hold drains `reader`.
#[test]
fn a_relay_another_node_writes_into_closes_once_the_moved_node_has_drained_however_it_writes() {
    for (way, kind, moved, closes) in [
        (
            "a route",
            ModelKind::Junction,
            "CREATE JUNCTION changed FROM input UNPARAMETRIZED
               TO aside INHERIT ALL FLUSH IMMEDIATE;",
            &["input"][..],
        ),
        (
            "a route's error arm",
            ModelKind::Junction,
            "CREATE JUNCTION changed FROM input UNPARAMETRIZED
               TO other INHERIT ALL FLUSH IMMEDIATE
               ON ANY ERROR SEND TO aside SET k = input.k, v = input.v;",
            &["input"][..],
        ),
        (
            "the node's own error arm",
            ModelKind::Junction,
            "CREATE JUNCTION changed FROM input FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED
               ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v
               TO other INHERIT ALL FLUSH IMMEDIATE;",
            &["input"][..],
        ),
        (
            "an emitter's error arm",
            ModelKind::Emitter,
            "CREATE CLIENT CONSUMER EMITTER changed FROM input TO SCHEMA rec
               MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
               INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE
               ON REJECTED ERROR SEND TO aside SET k = input.k, v = input.v;",
            &["input"][..],
        ),
        (
            "a correlation timeout",
            ModelKind::Correlator,
            "CREATE CORRELATOR changed LEFT FROM input RIGHT FROM second_input
               CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k
               MATCH EARLIEST MAX TIME 30s
               ON CORRELATION TIMEOUT SEND TO aside, DROP UNPARAMETRIZED
               TO other SET k = left.k, v = right.v FLUSH IMMEDIATE;",
            &["input", "second_input"][..],
        ),
    ] {
        let changed = node(kind, "changed");

        let hold = move_hold(
            way,
            &format!("{KEPT}{moved}"),
            std::slice::from_ref(&changed),
        );

        let mut held = vec!["aside"];
        held.extend(closes);
        assert_eq!(hold.relays, relays(&held), "{way}");
        assert_eq!(
            hold.order.phases(),
            [move_phase(closes, &[changed])],
            "{way}: what the moved node holds leaves it while `aside` is still open"
        );
    }
}

/// Only `late` reads `second_input`, and the whole hold drains `late`, so no phase closes it: a phase
/// that closed it would fence it although none of the units the phase drains reads it.
#[test]
fn a_relay_closes_with_the_first_moved_node_that_reads_it() {
    let changed = node(ModelKind::Junction, "changed");
    let late = node(ModelKind::Junction, "late");
    let nodes = format!(
        "{KEPT}
         CREATE JUNCTION changed FROM input UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION late FROM second_input UNPARAMETRIZED TO other INHERIT ALL FLUSH \
         IMMEDIATE;"
    );

    let moved = move_hold("late reader", &nodes, &[changed.clone(), late.clone()]);
    assert_eq!(moved.relays, relays(&["aside", "input", "second_input"]));
    assert_eq!(
        moved.order.phases(),
        [move_phase(&["input"], std::slice::from_ref(&changed))]
    );

    let altered = hold("late reader", &nodes, &[changed.clone(), late]);
    assert_eq!(
        altered.order.phases(),
        [phase(&["input", "second_input"], &[changed])],
        "an alteration still closes every relay as early as its order allows"
    );
}

/// `source` writes `input`, which `changed` reads, and `changed` writes into `aside`, which `kept`
/// writes into too. With `changed` moved as well, the rows of `source` reach `aside` through moved
/// nodes alone, so `source` only hands them on. While `changed` stays, it can hold them for `aside`,
/// so `source` waits until they are acknowledged.
#[test]
fn moved_ingestors_drain_first_only_when_their_rows_reach_the_hold() {
    let source = node(ModelKind::Ingestor, "source");
    let changed = node(ModelKind::Junction, "changed");
    let nodes = format!(
        "{KEPT}{SOURCE}
         CREATE JUNCTION changed FROM input UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;"
    );

    let both = move_hold("source", &nodes, &[source.clone(), changed.clone()]);
    assert_eq!(
        both.relays,
        relays(&["aside"]),
        "only the moved `source` writes into `input`"
    );
    assert_eq!(
        both.order.phases(),
        [
            hand_on_phase(std::slice::from_ref(&source)),
            move_phase(&[], std::slice::from_ref(&changed)),
        ]
    );

    let source_alone = move_hold("source alone", &nodes, std::slice::from_ref(&source));
    assert_eq!(source_alone.relays, relays(&["aside"]));
    assert_eq!(
        source_alone.order.phases(),
        [move_phase(&[], std::slice::from_ref(&source))],
        "the rows of `source` reach `aside` through `changed`, which stays where it is"
    );

    let apart = move_hold(
        "source apart",
        &format!("{KEPT}{SOURCE}"),
        std::slice::from_ref(&source),
    );
    assert_eq!(apart.relays, relays(&["aside"]));
    assert_eq!(
        apart.order,
        EntityHoldOrder::default(),
        "no row of `source` reaches `aside`, so it drains under the whole hold"
    );

    let beside = node(ModelKind::Ingestor, "beside");
    let two_sources = move_hold(
        "two sources",
        &format!(
            "{nodes}
             CREATE HTTP ENDPOINT INGESTOR beside FROM ingress MODE NO ACK ON QUIESCE
               BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
               TO second_input INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
             CREATE JUNCTION staying FROM second_input UNPARAMETRIZED
               TO aside INHERIT ALL FLUSH IMMEDIATE;"
        ),
        &[source.clone(), beside.clone(), changed.clone()],
    );
    assert_eq!(two_sources.relays, relays(&["aside"]));
    assert_eq!(
        two_sources.order.phases(),
        [
            hand_on_phase(&[source]),
            move_phase(&[], &[beside]),
            move_phase(&[], &[changed]),
        ],
        "only the rows of `beside` can wait in a node the move leaves in place"
    );
}

/// `staying` carries the rows of `input` on into `aside`. Once `aside` is closed it takes nothing more
/// in, so what `input` still holds for it would never leave `input`. Both changes hold `input` too,
/// for `changed`, and close `aside` only once `input` has emptied.
#[test]
fn a_relay_closes_only_once_the_held_relay_a_staying_node_carries_into_it_has_emptied() {
    const STAYING: &str = "
        CREATE JUNCTION staying FROM input UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;
        CREATE JUNCTION changed FROM input UNPARAMETRIZED TO other INHERIT ALL FLUSH IMMEDIATE;
    ";
    let changed = node(ModelKind::Junction, "changed");

    let altered = hold("altered", STAYING, std::slice::from_ref(&changed));
    assert_eq!(altered.relays, relays(&["aside", "input"]));
    assert_eq!(altered.order.phases(), [phase(&["input"], &[])]);

    let moved = move_hold("moved", STAYING, std::slice::from_ref(&changed));
    assert_eq!(moved.relays, relays(&["aside", "input"]));
    assert_eq!(
        moved.order.phases(),
        [emptying_phase(&["input"], &[changed])],
        "the move closes `input` for `changed` alone and does not wait for `changed` itself"
    );
}

/// Only the moved `changed` writes into `middle`, which the moved `second` reads. `staying` reads it
/// too and carries its rows on into `aside`. With `aside` closed, a busy `staying` would keep what
/// `middle` still has for `second`. So the move holds `middle`, which would stay open otherwise, and
/// empties it once `changed` has drained and before `aside` closes.
#[test]
fn a_move_empties_the_relay_between_moved_nodes_before_a_staying_reader_would_block_it() {
    let changed = node(ModelKind::Junction, "changed");
    let second = node(ModelKind::Junction, "second");
    let moved = [changed.clone(), second.clone()];
    let chain = "
        CREATE JUNCTION changed FROM input UNPARAMETRIZED TO middle INHERIT ALL FLUSH IMMEDIATE;
        CREATE JUNCTION second FROM middle UNPARAMETRIZED TO other INHERIT ALL FLUSH IMMEDIATE;
    ";

    let alone = move_hold("nobody else reads it", &format!("{KEPT}{chain}"), &moved);
    assert_eq!(alone.relays, relays(&["aside", "input"]));
    assert_eq!(alone.order, EntityHoldOrder::default());

    let shared = move_hold(
        "a staying reader",
        &format!(
            "{chain}
             CREATE JUNCTION staying FROM middle UNPARAMETRIZED
               TO aside INHERIT ALL FLUSH IMMEDIATE;"
        ),
        &moved,
    );
    assert_eq!(shared.relays, relays(&["aside", "input", "middle"]));
    assert_eq!(
        shared.order.phases(),
        [
            move_phase(&["input"], &[changed]),
            emptying_phase(&["middle"], &[second]),
        ]
    );
}

/// The change that moves `changed` creates `source`, which writes into the relay `changed` reads.
/// The running graph has no `source`, so no phase waits for it and the order is that of `changed`
/// alone.
#[test]
fn an_ingestor_the_running_graph_lacks_has_no_place_in_a_moves_order() {
    let source = node(ModelKind::Ingestor, "source");
    let changed = node(ModelKind::Junction, "changed");
    let (domain, models) = example_graph_models(
        "created source",
        &format!(
            "{BASE}{KEPT}
             CREATE JUNCTION changed FROM input UNPARAMETRIZED
               TO aside INHERIT ALL FLUSH IMMEDIATE;"
        ),
    );
    let running = scheduled(domain, models);

    for ingestors in [
        MovedIngestorTurn::WithTheHold,
        MovedIngestorTurn::BeforeAnyNodeFreezes,
    ] {
        let order = EntityHoldOrder::plan_move(
            &running,
            &single_units(&[source.clone(), changed.clone()]),
            &relays(&["aside", "input"]),
            HeldRows::OnOneClusterNode,
            ingestors,
        );

        assert_eq!(
            order.phases(),
            [move_phase(&["input"], std::slice::from_ref(&changed))],
            "{ingestors:?}"
        );
    }
}

#[test]
fn a_move_phase_drains_only_the_units_the_move_moves() {
    let changed = node(ModelKind::Junction, "changed");
    let reader = node(ModelKind::Junction, "reader");
    let (domain, models) = example_graph_models(
        "partition",
        &format!(
            "{BASE}{KEPT}
             CREATE JUNCTION changed FROM input UNPARAMETRIZED
               TO aside INHERIT ALL FLUSH IMMEDIATE;"
        ),
    );
    let schedule = scheduled(domain, models);
    let moved = [
        NodeUnitRef::new(changed.clone(), Unit::partition(1)),
        NodeUnitRef::new(reader, Unit::SINGLE),
    ];

    let order = EntityHoldOrder::plan_move(
        &schedule,
        &moved,
        &relays(&["aside", "input"]),
        HeldRows::OnOneClusterNode,
        MovedIngestorTurn::WithTheHold,
    );

    assert_eq!(
        order.phases(),
        [EntityHoldPhase {
            relays: relays(&["input"]),
            targets: EntityGateTargets::Units(vec![NodeUnitRef::new(changed, Unit::partition(1))]),
            drain: EntityHoldDrain::Emptied,
        }]
    );
}

/// The relays a generated graph's nodes read and write. A node writes only into relays that come
/// after every one it takes its work from, so no generated graph has a loop, and which relays a
/// node reads has nothing to do with its name.
const GENERATED_RELAYS: [&str; 6] = ["r0", "r1", "r2", "r3", "r4", "r5"];

/// The cluster nodes a generated graph's nodes run on.
const GENERATED_CLUSTER_NODES: [&str; 3] = ["node-1", "node-2", "node-3"];

/// A running graph without a loop, the nodes of it an alteration affects, or a planned move moves,
/// and the nodes the change that moves them creates. Every node and relay of it runs on one node of
/// the cluster.
struct GeneratedAlteration {
    domain: ScheduledDomain,
    schedule: DomainSchedule,
    affected: Vec<NodeRef>,
    /// The nodes only the changed domain has.
    created: Vec<NodeRef>,
    /// The domain once the change is in place, where the affected and the created nodes share one
    /// placement group.
    changed: ScheduledDomain,
}

/// Where a row of an ingestor can be while its acknowledgement is open: `holder` reads it from
/// `relay`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct UnfinishedRow {
    relay: RelayName,
    holder: NodeRef,
}

impl GeneratedAlteration {
    /// Up to seven nodes, each a junction of one or two inputs, `DETACHED` at times, or an
    /// ingestor, with a route and perhaps an error arm of its own, or a generator. The change may
    /// leave any of them alone, affect it or create it. Any node of the cluster may run any of
    /// them, and any relay.
    fn draw(entropy: &mut Entropy<'_>) -> Self {
        let mut models = GENERATED_RELAYS.map(|name| relay(name, "rec")).to_vec();
        let mut changed_models = models.clone();
        let mut affected = Vec::new();
        let mut created = Vec::new();
        let mut drawn = Vec::new();
        for index in 0..entropy.count(7) {
            let name = format!("n{index}");
            let [first, second] = [(); 2].map(|()| entropy.index(nonzero!(5_usize)));
            let later = GENERATED_RELAYS
                .iter()
                .copied()
                .skip(first.max(second))
                .skip(1)
                .collect::<Vec<_>>();
            let into = Self::pick(entropy, &later);
            let model = match entropy.byte() % 5 {
                0 => Self::generator(&name, GENERATED_RELAYS[first], into),
                4 => {
                    let Model::Ingestor(mut model) =
                        ingestor(&name, GENERATED_RELAYS[first], "codec", "client")
                    else {
                        unreachable!("the fixture builds an ingestor");
                    };
                    if entropy.flag() {
                        model.error_arms = arms_sending_to(into);
                    }
                    Model::Ingestor(model)
                }
                shape => {
                    let inputs = if shape < 3 {
                        vec![GENERATED_RELAYS[first], GENERATED_RELAYS[second]]
                    } else {
                        vec![GENERATED_RELAYS[first]]
                    };
                    let Model::Junction(mut model) = junction(&name, &inputs, into) else {
                        unreachable!("the fixture builds a junction");
                    };
                    if entropy.flag() {
                        let failed = Self::pick(entropy, &later);
                        model.error_arms = arms_sending_to(failed);
                    }
                    Model::Junction(model)
                }
            };
            drawn.push((model, entropy.byte() % 3));
        }
        // Drawn after every node, so an input that ends before them keeps its graph: attached
        // junctions, every node on the first cluster node.
        for (model, _) in &mut drawn {
            if let Model::Junction(junction) = model
                && entropy.byte() % 4 == 3
            {
                junction.mode = AckMode::Detached;
            }
        }
        for (model, fate) in drawn {
            changed_models.push(model.clone());
            match fate {
                0 => models.push(model),
                1 => {
                    affected.push(model.node_ref());
                    models.push(model);
                }
                _ => created.push(model.node_ref()),
            }
        }
        let mut running = Vec::new();
        for model in models {
            let runs_on = GENERATED_CLUSTER_NODES[entropy.index(nonzero!(3_usize))];
            let runs_on = named::<ClusterNodeName>(runs_on);
            let node = NodeSchedule::new(model, SchemaFingerprint::from_digest([0; 32]));
            running.push(node.placed_on(Some(runs_on.clone()), vec![runs_on]));
        }
        let domain = ScheduledDomain::new(named("generated"), running, Vec::new());
        let mut together = affected.clone();
        together.extend(created.iter().cloned());
        let mut placement_groups = Vec::new();
        if together.len() > 1 {
            let ungrouped = grouped_domain(named("generated"), changed_models.clone(), Vec::new());
            placement_groups.push(PlacementGroup {
                members: units_declared_in(&ungrouped.schedule, &together),
            });
        }
        let changed = grouped_domain(named("generated"), changed_models, placement_groups);
        Self {
            schedule: domain.schedule.clone(),
            domain,
            affected,
            created,
            changed,
        }
    }

    fn pick(entropy: &mut Entropy<'_>, relays: &[&'static str]) -> &'static str {
        let count = NonZeroUsize::new(relays.len());
        let count = count.assured("a generated node never takes its work from the last relay");
        relays[entropy.index(count)]
    }

    fn generator(name: &str, source: &str, into: &str) -> Model {
        Model::Generator(CreateGenerator {
            labels: Default::default(),
            name: named(name),
            materialized_relay: named(source),
            parametrized_by: NodeParametrization::unparametrized(),
            each: "1s".parse().assured("one second is a valid cadence"),
            output_routes: ProcessorOutputs::single(named(into)),
        })
    }

    fn intake(&self, node: &NodeRef) -> BTreeSet<RelayName> {
        let node = self.schedule.nodes.get(node);
        let node = node.assured("the test asks only for generated nodes");
        node.config.relay_access().intake().cloned().collect()
    }

    /// Every relay the rows leaving one of `relays` reach, through any number of nodes, and those
    /// relays themselves.
    fn reached_from(&self, relays: BTreeSet<RelayName>) -> BTreeSet<RelayName> {
        let mut reached = relays;
        loop {
            let before = reached.len();
            for node in self.schedule.nodes.values() {
                let access = node.config.relay_access();
                if access.intake().any(|relay| reached.contains(relay)) {
                    reached.extend(access.writes.iter().map(|write| write.relay.clone()));
                }
            }
            if reached.len() == before {
                return reached;
            }
        }
    }

    /// Every relay the rows leaving `node` reach.
    fn reached_by(&self, node: &NodeRef) -> BTreeSet<RelayName> {
        let node = self.schedule.nodes.get(node);
        let node = node.assured("the test asks only for generated nodes");
        let writes = node.config.relay_access().writes;
        self.reached_from(writes.iter().map(|write| write.relay.clone()).collect())
    }

    /// The relays the alteration has to hold: an affected node takes its work from each, and either
    /// a node the alteration leaves alone writes into it, nothing does, or its rows travel on into
    /// such a relay.
    fn relays_to_hold(&self) -> BTreeSet<RelayName> {
        let mut taken_from = BTreeSet::new();
        for node in &self.affected {
            taken_from.extend(self.intake(node));
        }
        let mut sampled_by_affected = BTreeSet::new();
        for node in &self.affected {
            if node.kind == ModelKind::Generator {
                sampled_by_affected.extend(self.intake(node));
            }
        }
        let mut written_by_affected_alone = BTreeSet::new();
        for relay in &taken_from {
            if sampled_by_affected.contains(relay) {
                continue;
            }
            let mut writers = Vec::new();
            for node in self.schedule.nodes.values() {
                let access = node.config.relay_access();
                if access.writes.iter().any(|write| write.relay == relay) {
                    writers.push(node.identity());
                }
            }
            if !writers.is_empty() && writers.iter().all(|writer| self.affected.contains(writer)) {
                written_by_affected_alone.insert(relay.clone());
            }
        }
        let held = taken_from
            .difference(&written_by_affected_alone)
            .cloned()
            .collect::<BTreeSet<_>>();
        taken_from
            .into_iter()
            .filter(|relay| !self.reached_from([relay.clone()].into()).is_disjoint(&held))
            .collect()
    }

    /// Every node that writes rows into `relay`, whichever way it writes them.
    fn writers_of(&self, relay: &RelayName) -> BTreeSet<NodeRef> {
        let mut writers = BTreeSet::new();
        for node in self.schedule.nodes.values() {
            for write in node.config.relay_access().writes {
                if write.relay == relay {
                    writers.insert(node.identity());
                }
            }
        }
        writers
    }

    /// The cluster node `node` runs on. A generated graph runs every unit of a node there, whatever
    /// units the node declares: the generated ingestor's is an instance.
    fn runs_on(&self, node: &NodeRef) -> ClusterNodeName {
        let placed = self.domain.node(node);
        let placed = placed.assured("the test asks only for generated nodes");
        let mut runs_on = placed.execution_nodes().into_iter();
        let first = runs_on.next();
        let first = first.assured("a generated graph places every node it runs");
        assert!(
            runs_on.next().is_none(),
            "a generated graph runs {node:?} on one cluster node"
        );
        first
    }

    /// Whether a row passes between cluster nodes on its way from the moved nodes that write into
    /// `relay`, through `relay`, to the moved nodes that read it.
    fn rows_pass_between_cluster_nodes(&self, relay: &RelayName) -> bool {
        let mut passed = BTreeSet::from([self.runs_on(&NodeRef::new(ModelKind::Relay, relay))]);
        for node in &self.affected {
            let access = self.writers_of(relay).contains(node) || self.intake(node).contains(relay);
            if access {
                passed.insert(self.runs_on(node));
            }
        }
        passed.len() > 1
    }

    /// Where the rows are that a hold of the affected nodes, an alteration's or a planned move's,
    /// waits for when it holds `held`: in those nodes, in the relays it holds and in every node that
    /// writes into one of them.
    fn rows_a_hold_waits_for(&self, held: &BTreeSet<RelayName>) -> HeldRows {
        let mut cluster_nodes = BTreeSet::new();
        for node in &self.affected {
            cluster_nodes.insert(self.runs_on(node));
        }
        for relay in held {
            cluster_nodes.insert(self.runs_on(&NodeRef::new(ModelKind::Relay, relay)));
            for writer in self.writers_of(relay) {
                cluster_nodes.insert(self.runs_on(&writer));
            }
        }
        if cluster_nodes.len() > 1 {
            HeldRows::AcrossClusterNodes
        } else {
            HeldRows::OnOneClusterNode
        }
    }

    /// Whether a row of `node` can reach a relay of `held` only once a node the move leaves in place
    /// has delivered it.
    fn rows_can_wait_in_a_staying_node(&self, node: &NodeRef, held: &BTreeSet<RelayName>) -> bool {
        let reached = self.reached_by(node);
        for scheduled in self.schedule.nodes.values() {
            let staying = scheduled.identity();
            if self.affected.contains(&staying) || self.intake(&staying).is_disjoint(&reached) {
                continue;
            }
            if !self.reached_by(&staying).is_disjoint(held) {
                return true;
            }
        }
        false
    }

    /// The nodes the change leaves alone that read rows from `relay` and carry them on into one of
    /// `held`. Such a node takes nothing more in once the relay it delivers into is closed.
    fn staying_carriers(&self, relay: &RelayName, held: &BTreeSet<RelayName>) -> Vec<NodeRef> {
        let mut carriers = Vec::new();
        for scheduled in self.schedule.nodes.values() {
            let staying = scheduled.identity();
            let reads = scheduled
                .config
                .relay_access()
                .record_inputs
                .contains(&relay);
            if !reads || self.affected.contains(&staying) {
                continue;
            }
            if !self.reached_by(&staying).is_disjoint(held) {
                carriers.push(staying);
            }
        }
        carriers
    }

    /// Checks that `relay` can still empty while a hold of `held` has closed `closed`: every staying
    /// node that reads it can deliver what it takes.
    fn assert_empties(
        &self,
        relay: &RelayName,
        held: &BTreeSet<RelayName>,
        closed: &BTreeSet<RelayName>,
        order: &EntityHoldOrder,
    ) {
        for carrier in self.staying_carriers(relay, held) {
            assert!(
                self.reached_by(&carrier).is_disjoint(closed),
                "{relay:?} never empties in {order:?}: {carrier:?} waits at a relay closed no \
                 later"
            );
        }
    }

    /// When a move of the affected nodes drains its ingestors: before any moved node freezes when a
    /// moved node that can hold one of their records runs on another cluster node than one of them.
    fn moved_ingestor_turn(&self) -> MovedIngestorTurn {
        let ingestors = self.affected_ingestors();
        let mut moved_holders = BTreeSet::new();
        for UnfinishedRow { relay: _, holder } in self.unfinished_rows() {
            if self.affected.contains(&holder) {
                moved_holders.insert(holder);
            }
        }
        let mut part_of = BTreeSet::new();
        for node in ingestors.union(&moved_holders) {
            part_of.insert(self.runs_on(node));
        }
        if !moved_holders.is_empty() && part_of.len() > 1 {
            MovedIngestorTurn::BeforeAnyNodeFreezes
        } else {
            MovedIngestorTurn::WithTheHold
        }
    }

    /// The affected ingestors.
    fn affected_ingestors(&self) -> BTreeSet<NodeRef> {
        let mut ingestors = BTreeSet::new();
        for node in &self.affected {
            if node.kind == ModelKind::Ingestor {
                ingestors.insert(node.clone());
            }
        }
        ingestors
    }

    /// Where a row of the affected ingestors can be while its acknowledgement is open: in each
    /// attached junction that reads a relay the row reaches. The ingestors' routes write the first
    /// such relays, and each such junction's route writes one more.
    fn unfinished_rows(&self) -> BTreeSet<UnfinishedRow> {
        let mut written = BTreeSet::new();
        for ingestor in self.affected_ingestors() {
            written.extend(self.routes_of(&ingestor));
        }
        let mut held = BTreeSet::new();
        loop {
            let before = held.len();
            for node in self.schedule.nodes.values() {
                let Model::Junction(junction) = node.config.as_ref() else {
                    continue;
                };
                if junction.mode == AckMode::Detached {
                    continue;
                }
                let holder = node.identity();
                for relay in self.intake(&holder) {
                    if written.contains(&relay) {
                        written.extend(self.routes_of(&holder));
                        held.insert(UnfinishedRow {
                            relay,
                            holder: holder.clone(),
                        });
                    }
                }
            }
            if held.len() == before {
                return held;
            }
        }
    }

    /// The relays the routes of `node` write, its error arm's left out.
    fn routes_of(&self, node: &NodeRef) -> BTreeSet<RelayName> {
        let node = self.schedule.nodes.get(node);
        let node = node.assured("the test asks only for generated nodes");
        let routes = match node.config.as_ref() {
            Model::Junction(junction) => &junction.output_routes,
            Model::Ingestor(ingestor) => &ingestor.output_routes,
            other => panic!("{:?} carries no row of an ingestor", other.kind()),
        };
        let mut written = BTreeSet::new();
        for route in &routes.routes {
            written.insert(route.relay.clone());
        }
        written
    }

    /// The relays a planned move of the affected nodes has to hold: a moved node takes its work from
    /// each, and a node the move leaves alone writes into it, nothing does, its rows pass between
    /// cluster nodes, or a moved generator samples it. A relay only moved nodes write into, on the one
    /// cluster node that runs it and them, stays open otherwise, so what they still hold reaches it,
    /// unless a staying node carries its rows on into a relay the move holds.
    fn relays_a_move_holds(&self) -> BTreeSet<RelayName> {
        let moved = self.affected.iter().cloned().collect::<BTreeSet<_>>();
        let mut held = BTreeSet::new();
        for node in &self.affected {
            for relay in self.intake(node) {
                let writers = self.writers_of(&relay);
                if writers.is_empty()
                    || !writers.is_subset(&moved)
                    || self.rows_pass_between_cluster_nodes(&relay)
                    || node.kind == ModelKind::Generator
                {
                    held.insert(relay);
                }
            }
        }
        loop {
            let before = held.len();
            for node in &self.affected {
                for relay in self.intake(node) {
                    if !self.staying_carriers(&relay, &held).is_empty() {
                        held.insert(relay);
                    }
                }
            }
            if held.len() == before {
                break;
            }
        }
        held
    }
}

/// A hold empties every affected node without one of them ever waiting at a relay the hold has
/// closed. The affected ingestors drain first, before any relay closes. Each later phase drains
/// nodes that can take nothing more in and whose rows reach no relay closed so far, and once the
/// phases are over no affected node is left whose rows reach a relay the whole hold closes. A relay
/// the hold closed can always empty too: no node the hold leaves alone waits with its rows at a relay
/// closed no later. No order needs fewer phases, since every later phase waits for a node or a relay
/// of the phase before it. A planned move of the same nodes keeps that safety with its own held
/// relays and narrower phases, which `check_move_of_the_same_nodes` states.
#[test]
fn bolero_every_affected_node_drains_before_its_rows_would_meet_a_closed_relay() {
    bolero::check!()
        .with_iterations(512)
        .with_max_len(96)
        .for_each(|bytes: &[u8]| {
            let alteration = GeneratedAlteration::draw(&mut Entropy::new(bytes));
            let affected = alteration.affected.clone();
            let plan = EntityGatePlan::for_model_change(
                Some(&alteration.schedule),
                affected.clone(),
                affected,
            );
            let held = plan.relays().iter().cloned().collect::<BTreeSet<_>>();
            assert_eq!(held, alteration.relays_to_hold());

            check_who_is_asked_for_the_records(&alteration, &plan);

            let order = plan.hold_order(Some(&alteration.domain));
            assert_eq!(
                order.whole(),
                EntityHoldDrain::Emptied,
                "an alteration copies no state, so each cluster node decides for itself"
            );
            // A row can pass from one cluster node to another only when two of them run what the hold
            // covers. Then every one of them hands on what it holds before a later phase closes more.
            let emptied = match alteration.rows_a_hold_waits_for(&held) {
                HeldRows::OnOneClusterNode => EntityHoldDrain::Emptied,
                HeldRows::AcrossClusterNodes => EntityHoldDrain::EmptiedOnceHandedOn,
            };
            let mut closed = BTreeSet::new();
            let mut drained = BTreeSet::new();
            let mut phases = order.phases().iter();
            let ingestors = alteration.affected_ingestors();
            if !ingestors.is_empty() && !held.is_empty() {
                let first = phases.next();
                let first = first.assured("a hold of an ingestor drains it in a phase of its own");
                assert!(
                    first.relays().is_empty(),
                    "{order:?} closes a relay before its ingestors have drained"
                );
                assert_eq!(first.drain(), EntityHoldDrain::Acknowledged, "{order:?}");
                let drains = first
                    .targets()
                    .entities()
                    .into_iter()
                    .collect::<BTreeSet<_>>();
                assert_eq!(drains, ingestors, "{order:?} drains the ingestors first");
                drained.extend(ingestors);
            }
            let mut before = None::<BTreeSet<RelayName>>;
            for phase in phases {
                assert!(!phase.relays().is_empty(), "{order:?} closes nothing once");
                assert_eq!(
                    phase.drain(),
                    emptied,
                    "a later phase of {order:?} relies on this one having drained everywhere"
                );
                for relay in phase.relays() {
                    assert!(held.contains(relay), "{order:?} closes {relay:?} unplanned");
                    assert!(closed.insert(relay.clone()), "{relay:?} closes twice");
                }
                let mut reached = BTreeSet::new();
                for relay in phase.relays() {
                    alteration.assert_empties(relay, &held, &closed, &order);
                    for carrier in alteration.staying_carriers(relay, &held) {
                        reached.extend(alteration.reached_by(&carrier));
                    }
                }
                assert!(
                    !phase.targets().entities().is_empty() || !reached.is_empty(),
                    "{order:?} has a phase that drains and empties nothing"
                );
                for node in phase.targets().entities() {
                    assert!(alteration.affected.contains(&node), "{node:?} stays as is");
                    let intake = alteration.intake(&node);
                    assert!(intake.is_subset(&closed), "{node:?} still takes rows in");
                    let delivers_into = alteration.reached_by(&node);
                    assert!(
                        delivers_into.is_disjoint(&closed),
                        "{node:?} waits at a relay {order:?} has closed"
                    );
                    if let Some(before) = &before {
                        assert!(
                            !intake.is_disjoint(before),
                            "{node:?} could have drained one phase earlier in {order:?}"
                        );
                    }
                    reached.extend(delivers_into);
                    assert!(drained.insert(node), "a node drains once in {order:?}");
                }
                before = Some(reached);
            }
            for node in &alteration.affected {
                assert!(
                    drained.contains(node) || alteration.reached_by(node).is_disjoint(&held),
                    "{node:?} would wait at a relay the whole hold closes after {order:?}"
                );
            }
            for relay in held.difference(&closed) {
                alteration.assert_empties(relay, &held, &held, &order);
            }
            check_move_of_the_same_nodes(&alteration);
        });
}

/// A hold asks exactly the cluster nodes on which a record of an affected ingestor can wait to be
/// finished, each for the nodes that can hold one there and the relays those read it from.
fn check_who_is_asked_for_the_records(alteration: &GeneratedAlteration, plan: &EntityGatePlan) {
    let mut expected = BTreeMap::<ClusterNodeName, BTreeSet<NodeRef>>::new();
    for UnfinishedRow { relay, holder } in alteration.unfinished_rows() {
        let asked = expected.entry(alteration.runs_on(&holder)).or_default();
        asked.insert(holder);
        asked.insert(NodeRef::new(ModelKind::Relay, &relay));
    }
    let carriers = plan.record_carriers(Some(&alteration.domain));
    let mut asked = BTreeMap::new();
    for (cluster_node, graph_nodes) in carriers.iter() {
        asked.insert(cluster_node.clone(), graph_nodes.clone());
    }
    assert_eq!(asked, expected);
}

/// The moved ingestors drain in a phase of their own exactly when `turn` has every one of them go
/// first or their rows reach a relay of `held`.
fn check_which_moved_ingestors_drain_first(
    alteration: &GeneratedAlteration,
    order: &EntityHoldOrder,
    held: &BTreeSet<RelayName>,
    turn: MovedIngestorTurn,
) {
    let mut drained_in_a_phase = BTreeSet::new();
    for phase in order.phases() {
        drained_in_a_phase.extend(phase.targets().entities());
    }
    let every_one_first = turn == MovedIngestorTurn::BeforeAnyNodeFreezes;
    for ingestor in &alteration.affected_ingestors() {
        let reaches_the_hold = !alteration.reached_by(ingestor).is_disjoint(held);
        assert_eq!(
            drained_in_a_phase.contains(ingestor),
            every_one_first || reaches_the_hold,
            "{ingestor:?} in {order:?}"
        );
    }
}

/// Every moved node that writes into a relay of `held` drains in an earlier phase than every moved
/// node that reads it, which therefore freezes only once nothing can reach it.
fn check_moved_writers_drain_before_their_readers(
    alteration: &GeneratedAlteration,
    order: &EntityHoldOrder,
    held: &BTreeSet<RelayName>,
) {
    let drains_in = |node: &NodeRef| {
        let phase = order.phases().iter().position(|phase| {
            !phase.drain().empties_relays() && phase.targets().entities().contains(node)
        });
        // What no phase drains, the whole hold does, after every phase.
        phase.unwrap_or(order.phases().len())
    };
    for reader in &alteration.affected {
        for relay in alteration.intake(reader).intersection(held) {
            for writer in alteration.writers_of(relay) {
                if !alteration.affected.contains(&writer) {
                    continue;
                }
                assert!(
                    drains_in(&writer) < drains_in(reader),
                    "{reader:?} may freeze in {order:?} before the rows {writer:?} holds reach it"
                );
            }
        }
    }
}

/// A planned move of the affected nodes, which the creation of the created ones sets off, empties
/// every affected node without one ever waiting at a relay its hold has closed, and no phase holds
/// more than the move does. The hold covers the whole placement group of the moved units, and
/// nothing of it the running graph lacks. Each phase drains moved nodes that take nothing more in,
/// from a closed relay or from one only moved nodes drained before write into, and whose rows reach
/// no relay closed so far; it closes only relays one of those nodes reads, and only their moved
/// units. A phase that drains no node closes relays a staying node carries on into a held one, for
/// the moved nodes that read them, and waits until they are empty. Once the phases are over no moved
/// node is left whose rows reach a relay the whole hold closes. Every moved node that writes into a
/// held relay drains in an earlier phase than every moved node that reads it, which therefore
/// freezes only once nothing can reach it. Where a row can still come from another cluster node,
/// every one of them hands on what it holds before any freezes what it runs; a move within one
/// cluster node asks for no such step. A moved ingestor drains in a phase of its own before any
/// moved node on another cluster node that can hold one of its records, and otherwise only when
/// its rows reach a held relay. It waits for its acknowledgements before the first relay closes
/// exactly in the first case, or when a node the move leaves in place can hold its rows for a
/// relay the move closes.
fn check_move_of_the_same_nodes(alteration: &GeneratedAlteration) {
    let units = units_declared_in(&alteration.changed.schedule, &alteration.affected);
    let plan = EntityGatePlan::for_ownership_handoff(
        Some(&alteration.domain),
        Some(&alteration.changed),
        units.first().cloned(),
    );
    let units = units.into_iter().collect::<BTreeSet<_>>();
    assert_eq!(
        plan.targets(),
        &EntityGateTargets::Units(units.iter().cloned().collect()),
        "a move holds the running members of the groups it moves and nothing else"
    );
    let held = plan.relays().iter().cloned().collect::<BTreeSet<_>>();
    assert_eq!(held, alteration.relays_a_move_holds());
    check_who_is_asked_for_the_records(alteration, &plan);

    let order = plan.hold_order(Some(&alteration.domain));
    let rows = alteration.rows_a_hold_waits_for(&held);
    let (emptied, relays_emptied) = match rows {
        HeldRows::OnOneClusterNode => (EntityHoldDrain::Emptied, EntityHoldDrain::RelaysEmptied),
        HeldRows::AcrossClusterNodes => (
            EntityHoldDrain::EmptiedOnceHandedOn,
            EntityHoldDrain::RelaysEmptiedEverywhere,
        ),
    };
    if held.is_empty() {
        assert_eq!(order, EntityHoldOrder::default());
    } else {
        assert_eq!(order.whole(), emptied, "{order:?}");
    }
    let mut with_created = units.clone();
    with_created.extend(units_declared_in(
        &alteration.changed.schedule,
        &alteration.created,
    ));
    let with_created = with_created.into_iter().collect::<Vec<_>>();
    let turn = alteration.moved_ingestor_turn();
    let drains_before_any_freeze = turn == MovedIngestorTurn::BeforeAnyNodeFreezes;
    assert_eq!(
        EntityHoldOrder::plan_move(
            &alteration.schedule,
            &with_created,
            plan.relays(),
            rows,
            turn,
        ),
        order,
        "a node the running graph lacks has no place in the order"
    );
    check_which_moved_ingestors_drain_first(alteration, &order, &held, turn);
    check_moved_writers_drain_before_their_readers(alteration, &order, &held);
    let mut closed = BTreeSet::new();
    let mut drained = BTreeSet::new();
    for phase in order.phases() {
        let EntityGateTargets::Units(targets) = phase.targets() else {
            panic!("{order:?} holds whole nodes in a move of units");
        };
        let mut nodes = phase.targets().entities();
        if phase.drain().empties_relays() {
            assert_eq!(phase.drain(), relays_emptied, "{order:?}");
            let mut readers = BTreeSet::new();
            for relay in phase.relays() {
                assert!(held.contains(relay), "{order:?} closes {relay:?} unplanned");
                assert!(closed.insert(relay.clone()), "{relay:?} closes twice");
                assert!(
                    !alteration.staying_carriers(relay, &held).is_empty(),
                    "{order:?} empties {relay:?} for nobody"
                );
                for node in &alteration.affected {
                    if alteration.intake(node).contains(relay) {
                        readers.insert(node.clone());
                    }
                }
            }
            assert!(!phase.relays().is_empty(), "{order:?} closes nothing once");
            assert_eq!(nodes.iter().cloned().collect::<BTreeSet<_>>(), readers);
            for relay in phase.relays() {
                alteration.assert_empties(relay, &held, &closed, &order);
            }
            // The phase waits for its relays alone, so it drains none of the nodes that read them.
            nodes.clear();
        }
        for node in &nodes {
            let drain = match node.kind {
                ModelKind::Ingestor
                    if drains_before_any_freeze
                        || alteration.rows_can_wait_in_a_staying_node(node, &held) =>
                {
                    EntityHoldDrain::Acknowledged
                }
                ModelKind::Ingestor => EntityHoldDrain::HandedOn,
                _ => emptied,
            };
            assert_eq!(phase.drain(), drain, "{node:?} in {order:?}");
        }
        if nodes.iter().any(|node| node.kind == ModelKind::Ingestor) {
            assert!(
                closed.is_empty() && phase.relays().is_empty(),
                "{order:?} closes a relay before a moved ingestor has drained"
            );
        }
        for target in targets {
            assert!(
                units.contains(target),
                "{target:?} does not move in {order:?}"
            );
        }
        for relay in phase.relays() {
            if phase.drain().empties_relays() {
                continue;
            }
            assert!(held.contains(relay), "{order:?} closes {relay:?} unplanned");
            assert!(closed.insert(relay.clone()), "{relay:?} closes twice");
            let mut read = false;
            for node in &nodes {
                if alteration.intake(node).contains(relay) {
                    read = true;
                }
            }
            assert!(
                read,
                "{order:?} closes {relay:?} before a node it drains reads it"
            );
        }
        for relay in phase.relays() {
            alteration.assert_empties(relay, &held, &closed, &order);
        }
        for node in &nodes {
            for relay in alteration.intake(node) {
                let written_by_drained_alone = alteration.writers_of(&relay).is_subset(&drained);
                assert!(
                    closed.contains(&relay) || written_by_drained_alone,
                    "{node:?} still takes rows in from {relay:?} in {order:?}"
                );
            }
            assert!(
                alteration.reached_by(node).is_disjoint(&closed),
                "{node:?} waits at a relay {order:?} has closed"
            );
        }
        for node in nodes {
            assert!(drained.insert(node), "a node drains once in {order:?}");
        }
    }
    for node in &alteration.affected {
        assert!(
            drained.contains(node) || alteration.reached_by(node).is_disjoint(&held),
            "{node:?} would wait at a relay the whole hold closes after {order:?}"
        );
    }
    for relay in held.difference(&closed) {
        alteration.assert_empties(relay, &held, &held, &order);
    }
}

/// A planned move keeps one hold, which grows phase by phase: each scope holds every relay and unit
/// of the phases up to it and drains as its phase does, and the last is the move's whole hold,
/// which drains as the whole hold does.
#[test]
fn a_growing_hold_adds_each_phase_to_the_ones_before_it_and_ends_with_the_whole_hold() {
    let first = node(ModelKind::Junction, "first");
    let second = node(ModelKind::Junction, "second");
    let third = node(ModelKind::Junction, "third");
    let mut relays_only = move_phase(&["middle"], std::slice::from_ref(&second));
    relays_only.drain = EntityHoldDrain::RelaysEmptied;
    let order = EntityHoldOrder::of_phases(
        vec![move_phase(&[], std::slice::from_ref(&first)), relays_only],
        EntityHoldDrain::EmptiedOnceHandedOn,
    );
    let whole = EntityGateTargets::Units(single_units(&[
        third.clone(),
        second.clone(),
        first.clone(),
    ]));

    let scopes = order.growing_scopes(&relays(&["result", "middle"]), &whole);

    let mut second_scope = move_phase(&["middle"], &[first.clone(), second.clone()]);
    second_scope.drain = EntityHoldDrain::RelaysEmptied;
    let mut whole_scope = move_phase(&["middle", "result"], &[first.clone(), second, third]);
    whole_scope.drain = EntityHoldDrain::EmptiedOnceHandedOn;
    assert_eq!(
        scopes,
        vec![
            move_phase(&[], std::slice::from_ref(&first)),
            second_scope,
            whole_scope,
        ]
    );
}

/// A scope that adds nothing to the one before it is not a step of its own: when the last phase
/// already holds everything, the whole hold follows it with nothing to add.
#[test]
fn a_growing_hold_leaves_out_a_scope_that_adds_nothing() {
    let first = node(ModelKind::Junction, "first");
    let second = node(ModelKind::Junction, "second");
    let order = EntityHoldOrder::of_phases(
        vec![
            move_phase(&[], std::slice::from_ref(&first)),
            move_phase(&["middle"], std::slice::from_ref(&second)),
        ],
        EntityHoldDrain::Emptied,
    );
    let whole = EntityGateTargets::Units(single_units(&[second.clone(), first.clone()]));

    let scopes = order.growing_scopes(&relays(&["middle"]), &whole);

    assert_eq!(
        scopes,
        vec![
            move_phase(&[], std::slice::from_ref(&first)),
            move_phase(&["middle"], &[first, second]),
        ]
    );

    let unordered = EntityHoldOrder::default().growing_scopes(&relays(&["middle"]), &whole);
    assert_eq!(
        unordered,
        vec![EntityHoldPhase {
            relays: relays(&["middle"]),
            targets: whole.normalized(),
            drain: EntityHoldDrain::Emptied,
        }],
        "a hold without phases takes on its whole scope at once"
    );
}
