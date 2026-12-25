use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClusterNodeName, ModelKind, ModelName, NodeRef, NodeSchedule, NodeUnitRef,
    OwnershipStateRecoveryOutcome, OwnershipTransition, ParametrizerPartitionEpoch,
    ResolvedParametrizerPartitions, ScheduledDomain, SchemaFingerprint, Unit,
};
use nonzero_ext::nonzero;

use super::StateLeftBehind;
use crate::registry::test_fixtures::{example_graph_models, followed_topic, units_named};

/// Two relays in front of whatever reads them, and one beside them for each kind of output.
const BASE: &str = "
    CREATE UNPACED DOMAIN behind;
    CREATE SCHEMA rec ( k STRING, v I64 );
    CREATE SCHEMA rec_key ( k STRING );
    CREATE SCHEMA tally ( total I64 );
    CREATE SCHEMA row_order ( v I64 );
    CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY answers SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY outgoing SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY totals SCHEMA tally UNPARAMETRIZED;
    CREATE RELAY kept SCHEMA rec UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
";

fn cluster_node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the tests name their cluster nodes validly")
}

fn single(kind: ModelKind, name: &str) -> NodeUnitRef {
    let name = ModelName::try_from(name).assured("the tests name their nodes validly");
    NodeUnitRef::new(NodeRef::new(kind, name), Unit::SINGLE)
}

/// Every node of `shape`, scheduled as `units` that all run on node-3.
fn installed_as(shape: &str, units: &[Unit]) -> ScheduledDomain {
    let (domain, models) = example_graph_models("state_left_behind", &format!("{BASE}{shape}"));
    let owner = cluster_node("node-3");
    ScheduledDomain::new(
        domain,
        models.into_iter().map(|model| {
            NodeSchedule::new(model, SchemaFingerprint::from_digest([0; 32]))
                .with_units(units)
                .placed_on(Some(owner.clone()), vec![owner.clone()])
        }),
        Vec::new(),
    )
}

fn installed(shape: &str) -> ScheduledDomain {
    installed_as(shape, &[Unit::SINGLE])
}

/// How a unit came to its next owner.
#[derive(Clone, Copy)]
enum Change {
    /// The cluster took it from the lost node `source` and went on from what was left.
    Forced(&'static str, OwnershipStateRecoveryOutcome),
    /// The node `source` handed it over with its state.
    Planned(&'static str),
}

/// `installed` after `change` has moved `units` to node-1.
fn moved(installed: &ScheduledDomain, units: &[NodeUnitRef], change: Change) -> ScheduledDomain {
    let (source, state_recovery) = match change {
        Change::Forced(source, outcome) => (source, outcome),
        Change::Planned(source) => (source, OwnershipStateRecoveryOutcome::Complete),
    };
    let destination = cluster_node("node-1");
    let mut desired = installed.clone();
    for unit in units {
        let unit = desired
            .placement
            .unit_mut(unit)
            .assured("the test moves units its graph has");
        unit.primary_node = Some(destination.clone());
        unit.assigned_nodes = vec![destination.clone()];
        unit.ownership_transition = Some(OwnershipTransition {
            id: "state-left-behind-test".into(),
            source: cluster_node(source),
            destination: destination.clone(),
            state_recovery,
            resets: Vec::new(),
        });
    }
    desired
}

fn confirming(
    installed: &ScheduledDomain,
    units: &[NodeUnitRef],
    change: Change,
) -> Vec<NodeUnitRef> {
    let desired = moved(installed, units, change);
    StateLeftBehind::between(installed, &desired, units)
        .confirming_units()
        .cloned()
        .collect()
}

/// Those of `units` whose due results `change` leaves to their next owner.
fn continued_elsewhere(
    installed: &ScheduledDomain,
    units: &[NodeUnitRef],
    change: Change,
) -> Vec<NodeUnitRef> {
    let desired = moved(installed, units, change);
    StateLeftBehind::between(installed, &desired, units)
        .units_continued_elsewhere()
        .cloned()
        .collect()
}

const LOST: Change = Change::Forced("node-3", OwnershipStateRecoveryOutcome::Unverified);

/// Partition 1 of some graph nodes that follow a topic, which node-2 runs. `changed` and `rows` keep
/// something for every key, the others nothing.
const PARTITION: [(&str, u32); 4] = [("feeder", 1), ("input", 1), ("changed", 1), ("rows", 1)];

/// The cluster took such a partition from node-2 and went on from what was left.
const TAKEN: Change = Change::Forced("node-2", OwnershipStateRecoveryOutcome::Unverified);

/// The epoch of a topic that grew from two partitions to four, while its keys move.
fn growth() -> ParametrizerPartitionEpoch {
    ParametrizerPartitionEpoch::changed(
        None,
        ResolvedParametrizerPartitions::Inherited(nonzero!(2u16)),
        ResolvedParametrizerPartitions::Inherited(nonzero!(4u16)),
    )
}

/// The units in which a row can wait in vain once `change` has moved `PARTITION`.
fn waiting_in_vain(running: &ScheduledDomain, change: Change) -> BTreeSet<NodeUnitRef> {
    let units = Vec::from_iter(units_named(running, &PARTITION));
    let desired = moved(running, &units, change);
    StateLeftBehind::between(running, &desired, &units)
        .units_waiting_in_vain()
        .cloned()
        .collect()
}

fn window(mode: &str) -> String {
    format!(
        "CREATE WINDOW PROCESSOR reader FROM incoming {mode} WIDTH 3 MESSAGES STEP 3 MESSAGES MAX \
         STATE SIZE 1MiB UNPARAMETRIZED TO totals SET total = COUNT(input.v);"
    )
}

fn reorderer(mode: &str) -> String {
    format!(
        "CREATE REORDERER reader FROM incoming {mode} BY SCHEMA row_order INHERIT v MAX TIME 10m \
         UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH IMMEDIATE;"
    )
}

fn guest(mode: &str) -> String {
    format!(
        "CREATE WASM PROCESSOR reader FROM incoming {mode} USING RESOURCE guest VERSION 1 FILE \
         'guest.wasm' MAX FUEL 1000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO \
         outgoing SET k = k, v = v;"
    )
}

fn junction(mode: &str, state: &str) -> String {
    format!(
        "CREATE JUNCTION reader FROM incoming {mode} UNPARAMETRIZED {state} TO outgoing INHERIT \
         ALL FLUSH IMMEDIATE;"
    )
}

#[test]
fn a_window_that_a_forced_recovery_takes_away_confirms_its_rows_itself() {
    let window = installed(&window("ATTACHED"));
    let units = [
        single(ModelKind::Relay, "incoming"),
        single(ModelKind::WindowProcessor, "reader"),
    ];
    for outcome in [
        OwnershipStateRecoveryOutcome::Unverified,
        OwnershipStateRecoveryOutcome::Reset,
    ] {
        assert_eq!(
            confirming(&window, &units, Change::Forced("node-3", outcome)),
            [single(ModelKind::WindowProcessor, "reader")]
        );
    }
}

/// Its guest may pass a row on or end it. Either way the guest's state has counted the row, and the
/// processor confirms it with that state.
#[test]
fn a_wasm_processor_that_a_forced_recovery_takes_away_confirms_its_rows_itself() {
    let guest = installed(&guest("ATTACHED"));
    let reader = single(ModelKind::WasmProcessor, "reader");
    let units = [
        single(ModelKind::Relay, "incoming"),
        reader.clone(),
        single(ModelKind::Relay, "outgoing"),
    ];
    assert_eq!(confirming(&guest, &units, LOST), [reader]);
}

#[test]
fn the_relay_beside_a_detached_reader_that_keeps_rows_confirms_them() {
    let correlator = "CREATE CORRELATOR reader LEFT FROM incoming RIGHT FROM answers DETACHED \
                      CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k MATCH EARLIEST \
                      MAX TIME 10m ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO outgoing \
                      SET k = left.k, v = right.v FLUSH IMMEDIATE;";
    let waiting = junction("DETACHED", "USING MATERIALIZED STATE kept REQUIRED WAIT");
    let cases = [
        (
            window("DETACHED"),
            ModelKind::WindowProcessor,
            vec!["incoming"],
        ),
        (
            reorderer("DETACHED"),
            ModelKind::Reorderer,
            vec!["incoming"],
        ),
        (
            correlator.into(),
            ModelKind::Correlator,
            vec!["answers", "incoming"],
        ),
        (waiting, ModelKind::Junction, vec!["incoming"]),
        (
            guest("DETACHED"),
            ModelKind::WasmProcessor,
            vec!["incoming"],
        ),
    ];
    for (shape, kind, relays) in cases {
        let installed = installed(&shape);
        let expected = relays
            .into_iter()
            .map(|relay| single(ModelKind::Relay, relay))
            .collect::<Vec<_>>();
        assert_eq!(
            confirming(&installed, &[single(kind, "reader")], LOST),
            expected,
            "{shape}"
        );
    }
}

/// The relay confirms a row it hands to a reader on another node before that node has it in its
/// state, whatever this change does.
#[test]
fn a_relay_on_another_node_than_its_detached_reader_is_not_told() {
    let mut installed = installed(&window("DETACHED"));
    let elsewhere = cluster_node("node-2");
    let relay = single(ModelKind::Relay, "incoming");
    let placed = installed
        .placement
        .unit_mut(&relay)
        .assured("the graph has the relay");
    placed.primary_node = Some(elsewhere.clone());
    placed.assigned_nodes = vec![elsewhere];
    assert_eq!(
        confirming(
            &installed,
            &[single(ModelKind::WindowProcessor, "reader")],
            LOST
        ),
        Vec::<NodeUnitRef>::new()
    );
}

#[test]
fn a_materialized_relay_confirms_the_rows_its_own_state_misses() {
    let installed = installed("");
    let units = [
        single(ModelKind::Relay, "incoming"),
        single(ModelKind::Relay, "kept"),
    ];
    assert_eq!(
        confirming(&installed, &units, LOST),
        [single(ModelKind::Relay, "kept")]
    );
}

/// A row such a processor answers for has gone on to its output, or is refused where the processor
/// ends with it.
#[test]
fn a_reader_that_passes_its_rows_on_loses_none_it_confirmed() {
    let deduplicator = "CREATE DEDUPLICATOR reader FROM incoming DETACHED DEDUPLICATE ON SCHEMA \
                        row_order INHERIT v MAX TIME 10m UNPARAMETRIZED TO outgoing INHERIT ALL \
                        FLUSH IMMEDIATE;";
    let cases = [
        (reorderer("ATTACHED"), ModelKind::Reorderer),
        (junction("ATTACHED", ""), ModelKind::Junction),
        (junction("DETACHED", ""), ModelKind::Junction),
        (deduplicator.into(), ModelKind::Deduplicator),
    ];
    for (shape, kind) in cases {
        let installed = installed(&shape);
        let units = [single(ModelKind::Relay, "incoming"), single(kind, "reader")];
        assert_eq!(
            confirming(&installed, &units, LOST),
            Vec::<NodeUnitRef>::new(),
            "{shape}"
        );
    }
}

#[test]
fn a_planned_move_carries_the_state_over() {
    for shape in [window("ATTACHED"), window("DETACHED")] {
        let installed = installed(&shape);
        let units = [
            single(ModelKind::Relay, "incoming"),
            single(ModelKind::Relay, "kept"),
            single(ModelKind::WindowProcessor, "reader"),
        ];
        assert_eq!(
            confirming(&installed, &units, Change::Planned("node-3")),
            Vec::<NodeUnitRef>::new(),
            "{shape}"
        );
    }
}

/// The cluster took the unit from node-3 while it could not be reached, and moved it on from
/// node-2 before node-3 learned of either.
#[test]
fn a_planned_move_from_another_node_does_not_carry_what_this_node_keeps() {
    let installed = installed(&window("ATTACHED"));
    let units = [single(ModelKind::WindowProcessor, "reader")];
    assert_eq!(
        confirming(&installed, &units, Change::Planned("node-2")),
        units
    );
}

#[test]
fn only_the_partitions_that_change_their_owner_leave_state_behind() {
    let partitions = [Unit::partition(0), Unit::partition(1)];
    let unit = |kind, name: &str, unit| NodeUnitRef::new(single(kind, name).node, unit);
    let taken = [unit(ModelKind::WindowProcessor, "reader", partitions[1])];
    assert_eq!(
        confirming(
            &installed_as(&window("ATTACHED"), &partitions),
            &taken,
            LOST
        ),
        taken
    );
    assert_eq!(
        confirming(
            &installed_as(&window("DETACHED"), &partitions),
            &taken,
            LOST
        ),
        [unit(ModelKind::Relay, "incoming", partitions[1])]
    );
}

/// Whoever goes on from a copy of a window or a guest sends what falls due in it, however the rows
/// in it were confirmed. Where no copy was left, nobody but the former owner has that.
#[test]
fn what_falls_due_in_a_copy_is_the_next_owners_to_send() {
    let cases = [
        (window("ATTACHED"), ModelKind::WindowProcessor),
        (window("DETACHED"), ModelKind::WindowProcessor),
        (guest("ATTACHED"), ModelKind::WasmProcessor),
        (guest("DETACHED"), ModelKind::WasmProcessor),
    ];
    let without_a_copy = Change::Forced("node-3", OwnershipStateRecoveryOutcome::Reset);
    for (shape, kind) in cases {
        let installed = installed(&shape);
        let units = [single(kind, "reader")];
        // Node-2 moved the unit on before node-3 had learned that it was taken away.
        let moved_on = Change::Planned("node-2");
        for change in [LOST, moved_on] {
            assert_eq!(
                continued_elsewhere(&installed, &units, change),
                units,
                "{shape}"
            );
        }
        // A planned move freezes the unit before it copies it, so nothing leaves the unit anyway.
        let planned = Change::Planned("node-3");
        for change in [without_a_copy, planned] {
            assert_eq!(
                continued_elsewhere(&installed, &units, change),
                Vec::<NodeUnitRef>::new(),
                "{shape}"
            );
        }
    }
}

/// The rows these hold leave at some time as well, but each is still owed to its source, which
/// sends it again to the next owner.
#[test]
fn a_reader_that_owes_its_rows_to_their_sources_goes_on_sending_them() {
    let cases = [
        (reorderer("ATTACHED"), ModelKind::Reorderer),
        (reorderer("DETACHED"), ModelKind::Reorderer),
        (junction("ATTACHED", ""), ModelKind::Junction),
    ];
    for (shape, kind) in cases {
        let installed = installed(&shape);
        let units = [single(ModelKind::Relay, "incoming"), single(kind, "reader")];
        assert_eq!(
            continued_elsewhere(&installed, &units, LOST),
            Vec::<NodeUnitRef>::new(),
            "{shape}"
        );
    }
}

/// A new replica changes a unit's assignment, not its owner.
#[test]
fn a_unit_that_keeps_its_owner_keeps_its_state() {
    let installed = installed(&window("ATTACHED"));
    let reader = single(ModelKind::WindowProcessor, "reader");
    let mut desired = moved(&installed, std::slice::from_ref(&reader), LOST);
    let owner = cluster_node("node-3");
    desired
        .placement
        .unit_mut(&reader)
        .assured("the graph has the window")
        .primary_node = Some(owner);
    assert_eq!(
        StateLeftBehind::between(&installed, &desired, &[reader]),
        StateLeftBehind::default()
    );
}

/// While the topic's keys move, a row waits in a unit that keeps something for its key until another
/// unit has taken that over. Whoever does so turns to the unit's next owner, whatever that has of the
/// state. A unit that keeps nothing for a key has no row waiting.
#[test]
fn a_row_waits_in_vain_in_a_unit_that_was_taken_away_while_keys_move() {
    let running = followed_topic("taken away", "", Some(growth()));
    let without_a_copy = Change::Forced("node-2", OwnershipStateRecoveryOutcome::Reset);
    // Node-3 had taken the partition over and moved it on before node-2 learned of either.
    let moved_on = Change::Planned("node-3");
    for change in [TAKEN, without_a_copy, moved_on] {
        assert_eq!(
            waiting_in_vain(&running, change),
            units_named(&running, &[("changed", 1), ("rows", 1)])
        );
    }
}

/// The cluster took the partition for lost and found no node that could go on with it. So nobody asks
/// for its keys at all. Nobody goes on without the state node-2 has either.
#[test]
fn a_row_waits_in_vain_in_a_unit_that_no_node_owns_any_more() {
    let running = followed_topic("unowned", "", Some(growth()));
    let units = Vec::from_iter(units_named(&running, &PARTITION));
    let mut desired = running.clone();
    for unit in &units {
        let unit = desired
            .placement
            .unit_mut(unit)
            .assured("the fixture's graph has the unit");
        unit.primary_node = None;
        unit.assigned_nodes = Vec::new();
    }
    let left_behind = StateLeftBehind::between(&running, &desired, &units);
    let waiting = left_behind.units_waiting_in_vain().cloned();
    assert_eq!(
        BTreeSet::from_iter(waiting),
        units_named(&running, &[("changed", 1), ("rows", 1)])
    );
    assert_eq!(left_behind.confirming_units().next(), None);
    assert_eq!(left_behind.units_continued_elsewhere().next(), None);
}

/// It waits for every row in its units before it takes them from their node.
#[test]
fn a_planned_move_leaves_no_row_waiting_in_vain() {
    let running = followed_topic("planned", "", Some(growth()));
    assert_eq!(
        waiting_in_vain(&running, Change::Planned("node-2")),
        BTreeSet::new()
    );
}

/// No key moves before the topic grows or after its keys have settled. With declared counts, every
/// record of a key goes where the key goes.
#[test]
fn no_row_waits_for_its_key_while_every_record_of_it_goes_to_one_partition() {
    let declared = ParametrizerPartitionEpoch::changed(
        None,
        ResolvedParametrizerPartitions::Direct(nonzero!(2u16)),
        ResolvedParametrizerPartitions::Direct(nonzero!(4u16)),
    );
    for epoch in [None, Some(growth().retired()), Some(declared)] {
        let running = followed_topic("no key to wait for", "", epoch);
        assert_eq!(waiting_in_vain(&running, TAKEN), BTreeSet::new());
    }
}
