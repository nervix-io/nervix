use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClusterNodeName, Model, ModelKind, ModelName, NodeRef, NodeSchedule, NodeUnitRef,
    ScheduledDomain, SchemaFingerprint, Unit,
};

use super::{CopyChain, CopyPhase, PublicationRehearsal, UnitCopy};
use crate::registry::{
    entity_gate::EntityGatePlan,
    test_fixtures::{ingestor, junction, named, relay},
};

fn cluster_node(name: &str) -> ClusterNodeName {
    named(name)
}

fn cluster_nodes(names: &[&str]) -> BTreeSet<ClusterNodeName> {
    names.iter().map(|name| cluster_node(name)).collect()
}

fn graph_node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(kind, named::<ModelName>(name))
}

fn instance(index: u64) -> Unit {
    Unit::try_instance(index).assured("a small instance index fits its unit")
}

fn reader_unit(index: u64) -> NodeUnitRef {
    NodeUnitRef::new(graph_node(ModelKind::Ingestor, "reader"), instance(index))
}

fn route_unit() -> NodeUnitRef {
    NodeUnitRef::new(graph_node(ModelKind::Junction, "route"), Unit::SINGLE)
}

fn placed_on(model: Model, names: &[&str]) -> NodeSchedule {
    let assigned = names
        .iter()
        .map(|name| cluster_node(name))
        .collect::<Vec<_>>();
    NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]))
        .placed_on(assigned.first().cloned(), assigned)
}

/// A domain whose ingestor `reader` runs one instance on each of `instances` and writes the relay
/// that `route`, on `route`, reads. The first cluster node of an instance owns it, and the others
/// keep its replicas.
fn domain(instances: &[&[&str]], route: &str) -> ScheduledDomain {
    let mut units = Vec::new();
    for (index, _) in (0_u64..).zip(instances) {
        units.push(instance(index));
    }
    let mut reader = NodeSchedule::new(
        ingestor("reader", "incoming", "codec", "client"),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .with_units(&units);
    for (unit, names) in units.into_iter().zip(instances) {
        let assigned = names
            .iter()
            .map(|name| cluster_node(name))
            .collect::<Vec<_>>();
        reader
            .placement
            .place_unit(unit, assigned.first().cloned(), assigned);
    }
    ScheduledDomain::new(
        named("rehearsed"),
        [
            reader,
            placed_on(relay("incoming", "rec"), &[route]),
            placed_on(junction("route", &["incoming"], "outgoing"), &[route]),
            placed_on(relay("outgoing", "rec"), &[route]),
        ],
        Vec::new(),
    )
}

fn copy(unit: NodeUnitRef, owner: &str, readers: u32) -> UnitCopy {
    UnitCopy {
        unit,
        owner: cluster_node(owner),
        readers: NonZeroU32::new(readers).assured("the test counts at least one reader"),
    }
}

fn chain(steps: &[&[UnitCopy]]) -> CopyChain {
    CopyChain {
        steps: steps.iter().map(|step| step.to_vec()).collect(),
    }
}

/// The units each cluster node takes over, by cluster node.
fn taken_over(
    nodes: &[(&str, &[NodeUnitRef])],
) -> BTreeMap<ClusterNodeName, BTreeSet<NodeUnitRef>> {
    let mut taken_over = BTreeMap::new();
    for (name, units) in nodes {
        taken_over.insert(cluster_node(name), units.iter().cloned().collect());
    }
    taken_over
}

fn phase(chains: &[CopyChain]) -> CopyPhase {
    CopyPhase {
        chains: chains.to_vec(),
    }
}

/// The handoff saves every running unit at once, has each next unit read them one after another, and
/// then has the owner and the replicas of a next unit take its state over in turn. Three next units
/// read each running one at the same time. The owner and every replica record a unit they take over.
#[test]
fn a_regrouped_ingestor_is_saved_then_read_then_taken_over() {
    let running = domain(&[&["node-1", "node-4"], &["node-2"]], "node-1");
    let next = domain(
        &[
            &["node-1", "node-4"],
            &["node-2"],
            &["node-3", "node-1", "node-4"],
        ],
        "node-1",
    );

    let rehearsal = PublicationRehearsal::of(&running, &next, None, [0, 1, 2].map(reader_unit));

    let both = [
        copy(reader_unit(0), "node-1", 3),
        copy(reader_unit(1), "node-2", 3),
    ];
    let [first, second] = both.clone();
    assert_eq!(
        rehearsal.copies(),
        [
            phase(&[chain(&[&[
                copy(reader_unit(0), "node-1", 1),
                copy(reader_unit(1), "node-2", 1),
            ]])]),
            phase(&[chain(&[&[first], &[second]])]),
            phase(&[chain(&[&both, &both, &both])]),
        ]
    );
    assert_eq!(
        rehearsal.handoff_nodes(),
        &cluster_nodes(&["node-1", "node-2", "node-3", "node-4"])
    );
    let first_and_last = [reader_unit(0), reader_unit(2)];
    assert_eq!(
        rehearsal.taken_over(),
        &taken_over(&[
            ("node-1", &first_and_last),
            ("node-2", &[reader_unit(1)]),
            ("node-3", &[reader_unit(2)]),
            ("node-4", &first_and_last),
        ])
    );
}

/// Only the units that get an owner take state over, so one the scheduler left unplaced reads
/// nothing and counts on no cluster node.
#[test]
fn a_next_unit_without_an_owner_takes_nothing_over() {
    let running = domain(&[&["node-1"]], "node-1");
    let next = domain(&[&["node-1"], &["node-2"], &[]], "node-1");

    let rehearsal = PublicationRehearsal::of(&running, &next, None, [0, 1].map(reader_unit));

    let read = copy(reader_unit(0), "node-1", 2);
    assert_eq!(
        rehearsal.copies(),
        [
            phase(&[chain(&[&[copy(reader_unit(0), "node-1", 1)]])]),
            phase(&[chain(&[&[read.clone()]])]),
            phase(&[chain(&[&[read]])]),
        ]
    );
    assert_eq!(
        rehearsal.handoff_nodes(),
        &cluster_nodes(&["node-1", "node-2"])
    );
    assert_eq!(
        rehearsal.taken_over(),
        &taken_over(&[("node-1", &[reader_unit(0)]), ("node-2", &[reader_unit(1)])])
    );
}

/// Any other moved unit takes its own state elsewhere: its owner saves it, and the new owner copies
/// and records it. The replicas of such a unit follow later and hold nothing up.
#[test]
fn a_unit_that_only_changes_its_owner_is_saved_and_copied_once() {
    let running = domain(&[&["node-1"], &["node-2"]], "node-1");
    let next = domain(&[&["node-1"], &["node-3", "node-4"]], "node-2");

    let rehearsal = PublicationRehearsal::of(&running, &next, None, [reader_unit(1), route_unit()]);

    let moved = phase(&[
        chain(&[&[copy(route_unit(), "node-1", 1)]]),
        chain(&[&[copy(reader_unit(1), "node-2", 1)]]),
    ]);
    let [freeze, capture, take_over] = rehearsal.copies() else {
        panic!("a handoff has three parts");
    };
    assert_eq!(freeze, &CopyPhase::default());
    assert_eq!(in_unit_order(capture), in_unit_order(&moved));
    assert_eq!(in_unit_order(take_over), in_unit_order(&moved));
    assert_eq!(
        rehearsal.handoff_nodes(),
        &cluster_nodes(&["node-1", "node-2", "node-3"])
    );
    assert_eq!(
        rehearsal.taken_over(),
        &taken_over(&[("node-2", &[route_unit()]), ("node-3", &[reader_unit(1)])])
    );
}

/// The chains of a phase, which run at the same time, by the units they copy.
fn in_unit_order(phase: &CopyPhase) -> BTreeMap<Vec<NodeUnitRef>, CopyChain> {
    let mut chains = BTreeMap::new();
    for chain in &phase.chains {
        let units = chain.steps.iter().flatten().map(|copy| copy.unit.clone());
        chains.insert(units.collect(), chain.clone());
    }
    chains
}

/// The next schedule may no longer run a graph node, which then has no state to hand over.
#[test]
fn a_graph_node_that_ends_hands_nothing_over() {
    let running = domain(&[&["node-1"]], "node-1");
    let next = ScheduledDomain::new(
        named("rehearsed"),
        [placed_on(relay("incoming", "rec"), &["node-1"])],
        Vec::new(),
    );

    let rehearsal = PublicationRehearsal::of(&running, &next, None, [route_unit()]);

    assert!(
        rehearsal
            .copies()
            .iter()
            .all(|phase| phase.chains.is_empty())
    );
    assert!(rehearsal.handoff_nodes().is_empty());
    assert!(rehearsal.taken_over().is_empty());
}

/// An instance without an owner has nobody to hand its state over, so the handoff regroups nothing
/// and moves only the units whose owner changes.
#[test]
fn an_ingestor_with_an_unowned_instance_is_not_regrouped() {
    let mut running = domain(&[&["node-1"], &["node-2"]], "node-1");
    running
        .placement
        .unit_mut(&reader_unit(1))
        .verified("the fixture schedules two instances")
        .primary_node = None;
    let next = domain(&[&["node-3"], &["node-2"], &["node-1"]], "node-1");

    let rehearsal = PublicationRehearsal::of(&running, &next, None, [reader_unit(0)]);

    let moved = phase(&[chain(&[&[copy(reader_unit(0), "node-1", 1)]])]);
    assert_eq!(
        rehearsal.copies(),
        [CopyPhase::default(), moved.clone(), moved]
    );
    assert_eq!(
        rehearsal.handoff_nodes(),
        &cluster_nodes(&["node-1", "node-3"])
    );
    assert_eq!(
        rehearsal.taken_over(),
        &taken_over(&[("node-3", &[reader_unit(0)])])
    );
}

/// A cluster node that is to take a unit over refuses it while an earlier planned move still holds
/// the graph node there, so it is asked before it runs any unit of it. The others are asked about
/// the work the gates drain on them.
#[test]
fn a_cluster_node_is_asked_about_what_it_takes_over() {
    let running = domain(&[&["node-1"], &["node-2"]], "node-4");
    let next = domain(&[&["node-1"], &["node-2"], &["node-3"]], "node-4");
    let reader = graph_node(ModelKind::Ingestor, "reader");

    let rehearsal = PublicationRehearsal::of(&running, &next, None, [0, 1, 2].map(reader_unit));

    assert_eq!(
        rehearsal.drained_work().on(&cluster_node("node-3")),
        None,
        "nothing runs there yet"
    );
    assert_eq!(
        rehearsal.asked_on(&cluster_node("node-3")),
        BTreeSet::from([reader.clone()])
    );
    for name in ["node-1", "node-2", "node-4"] {
        let drained = rehearsal
            .drained_work()
            .on(&cluster_node(name))
            .verified("a unit of the ingestor, or what its records pass, runs there");
        assert_eq!(&rehearsal.asked_on(&cluster_node(name)), drained, "{name}");
    }
    assert!(
        !rehearsal
            .asked_on(&cluster_node("node-4"))
            .contains(&reader)
    );
    assert!(rehearsal.asked_on(&cluster_node("node-5")).is_empty());
}

/// A publication drains behind two gates: the one of its change and the one of its handoff. Without
/// either it waits for nothing.
#[test]
fn the_drained_work_is_that_of_the_change_and_of_the_handoff() {
    let running = domain(&[&["node-1"], &["node-2"]], "node-3");
    let next = domain(&[&["node-1"], &["node-2"]], "node-1");
    let reader = graph_node(ModelKind::Ingestor, "reader");
    let route = graph_node(ModelKind::Junction, "route");
    let incoming = graph_node(ModelKind::Relay, "incoming");
    let change = EntityGatePlan::for_model_change(
        Some(&running.schedule),
        [reader.clone()],
        [reader.clone()],
    );

    let nothing = PublicationRehearsal::of(&running, &next, None, []);
    assert_eq!(nothing.drained_work().iter().count(), 0);

    let handoff = PublicationRehearsal::of(&running, &next, None, [route_unit()]);
    assert_eq!(handoff.drained_work().on(&cluster_node("node-1")), None);
    let on_route = handoff
        .drained_work()
        .on(&cluster_node("node-3"))
        .verified("the moved junction runs on node-3");
    assert!(on_route.contains(&route) && on_route.contains(&incoming));

    let both = PublicationRehearsal::of(&running, &next, Some(&change), [route_unit()]);
    for name in ["node-1", "node-2"] {
        assert_eq!(
            both.drained_work().on(&cluster_node(name)),
            Some(&BTreeSet::from([reader.clone()])),
            "{name} runs one instance of the held ingestor"
        );
    }
    let on_route = both
        .drained_work()
        .on(&cluster_node("node-3"))
        .verified("the moved junction runs on node-3");
    assert!(on_route.contains(&route) && on_route.contains(&incoming));
}
