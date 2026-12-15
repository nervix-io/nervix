use nervix_models::{
    ModelKind, ModelName, NodeRef, NodeSchedule, NodeUnitRef, RelayName, ScheduledDomain,
    SchemaFingerprint, Unit,
};

use super::OwnershipHoldWaves;
use crate::registry::{entity_gate::EntityGatePlan, test_fixtures::example_graph_models};

/// The relays, schemas and endpoints every shape below builds on.
const BASE: &str = "
    CREATE UNPACED DOMAIN waves;
    CREATE SCHEMA rec ( k STRING, v I64 );
    CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
    CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
    CREATE VHOST edge waves.example.com;
    CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
    CREATE HTTP ENDPOINT side_ingress ON edge PATH '/side';
    CREATE RELAY input SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY side SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY x SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY r SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY y SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY r2 SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY out SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY out2 SCHEMA rec UNPARAMETRIZED;
    CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB
        RESPOND IMMEDIATE DECODE USING rec_codec TO input INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
";

fn scheduled(name: &str, shape: &str) -> ScheduledDomain {
    let source = format!("{BASE}{shape}");
    let (domain, models) = example_graph_models(name, &source);
    ScheduledDomain::new(
        domain,
        models
            .into_iter()
            .map(|model| NodeSchedule::new(model, SchemaFingerprint::from_digest([0; 32]))),
        Vec::new(),
    )
}

fn junction(name: &str) -> NodeRef {
    NodeRef::new(
        ModelKind::Junction,
        ModelName::parse(name).expect("the test names a valid junction"),
    )
}

fn relays(names: &[&str]) -> Vec<RelayName> {
    names
        .iter()
        .map(|name| RelayName::parse(name).expect("the test names a valid relay"))
        .collect()
}

/// The waves of the move of `moved`, each as the relays it holds and the junctions that drain by
/// its end.
fn waves_of(existing: &ScheduledDomain, moved: &[&str]) -> Vec<(Vec<RelayName>, Vec<NodeRef>)> {
    let units = moved
        .iter()
        .map(|name| NodeUnitRef::new(junction(name), Unit::SINGLE));
    let gate = EntityGatePlan::for_ownership_handoff(Some(existing), None, units);
    let waves = OwnershipHoldWaves::plan(&existing.schedule, &gate);
    waves
        .waves()
        .iter()
        .map(|wave| (wave.relays().to_vec(), wave.affected_entities()))
        .collect()
}

#[test]
fn a_move_of_a_connected_chain_holds_its_inputs_in_one_wave() {
    let existing = scheduled(
        "chain",
        "CREATE JUNCTION a FROM input UNPARAMETRIZED TO x INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION w FROM x UNPARAMETRIZED TO out INHERIT ALL FLUSH IMMEDIATE;",
    );

    assert_eq!(
        waves_of(&existing, &["a", "w"]),
        [(relays(&["input"]), vec![junction("a"), junction("w")])],
        "the relay between the moved junctions stays open, and the move holds its input at once"
    );
}

/// A junction that stays reads the relay between two moved junctions and writes a relay a third
/// moved junction reads. The move holds that relay only once the junctions upstream drained, so the
/// junction that stays can still deliver what they sent it.
#[test]
fn a_unit_that_stays_between_moved_units_puts_the_relay_it_writes_in_a_later_wave() {
    let existing = scheduled(
        "between",
        "CREATE JUNCTION a FROM input UNPARAMETRIZED TO x INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION w FROM x UNPARAMETRIZED TO out INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION c FROM x UNPARAMETRIZED TO r INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION m FROM r UNPARAMETRIZED TO out2 INHERIT ALL FLUSH IMMEDIATE;",
    );

    assert_eq!(
        waves_of(&existing, &["a", "w", "m"]),
        [
            (relays(&["input"]), vec![junction("a"), junction("w")]),
            (
                relays(&["input", "r"]),
                vec![junction("a"), junction("m"), junction("w")]
            ),
        ]
    );
}

/// A relay that a moved junction and a junction that stays both write is held once the moved
/// writer drained into it.
#[test]
fn a_relay_a_moved_unit_writes_beside_a_unit_that_stays_is_held_after_its_moved_writer_drains() {
    let existing = scheduled(
        "mixed",
        "CREATE JUNCTION a FROM input UNPARAMETRIZED TO r INHERIT ALL FLUSH IMMEDIATE;
         CREATE HTTP ENDPOINT INGESTOR side_intake FROM side_ingress MODE NO ACK ON QUIESCE
             BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec TO side INHERIT ALL
             UNPARAMETRIZED FLUSH IMMEDIATE;
         CREATE JUNCTION d FROM side UNPARAMETRIZED TO r INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION m FROM r UNPARAMETRIZED TO out INHERIT ALL FLUSH IMMEDIATE;",
    );

    assert_eq!(
        waves_of(&existing, &["a", "m"]),
        [
            (relays(&["input"]), vec![junction("a")]),
            (relays(&["input", "r"]), vec![junction("a"), junction("m")]),
        ]
    );
}

#[test]
fn every_unit_that_stays_between_moved_units_adds_a_wave() {
    let existing = scheduled(
        "chain_of_waves",
        "CREATE JUNCTION a FROM input UNPARAMETRIZED TO x INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION c FROM x UNPARAMETRIZED TO r INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION m FROM r UNPARAMETRIZED TO y INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION c2 FROM y UNPARAMETRIZED TO r2 INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION m2 FROM r2 UNPARAMETRIZED TO out INHERIT ALL FLUSH IMMEDIATE;",
    );

    assert_eq!(
        waves_of(&existing, &["a", "m", "m2"]),
        [
            (relays(&["input"]), vec![junction("a")]),
            (relays(&["input", "r"]), vec![junction("a"), junction("m")]),
            (
                relays(&["input", "r", "r2"]),
                vec![junction("a"), junction("m"), junction("m2")]
            ),
        ]
    );
}

/// Two moved chains that no unit connects drain side by side.
#[test]
fn moved_units_no_unit_connects_share_the_first_wave() {
    let existing = scheduled(
        "side_by_side",
        "CREATE HTTP ENDPOINT INGESTOR side_intake FROM side_ingress MODE NO ACK ON QUIESCE
             BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec TO side INHERIT ALL
             UNPARAMETRIZED FLUSH IMMEDIATE;
         CREATE JUNCTION a FROM input UNPARAMETRIZED TO out INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION b FROM side UNPARAMETRIZED TO out2 INHERIT ALL FLUSH IMMEDIATE;",
    );

    assert_eq!(
        waves_of(&existing, &["a", "b"]),
        [(
            relays(&["input", "side"]),
            vec![junction("a"), junction("b")]
        )]
    );
}
