use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use nervix_models::{
    DomainSchedule, IngestorName, ModelKind, ModelName, NodeRef, RelayName, ScheduledNode,
    SchemaFingerprint,
};

use super::{RecordFlow, SwapStopOrder};
use crate::registry::test_fixtures::example_graph_models;

/// The relays, schemas and endpoint every shape below builds on.
const BASE: &str = "
    CREATE UNPACED DOMAIN stops;
    CREATE SCHEMA rec ( k STRING, v I64 );
    CREATE SCHEMA rec_key ( k STRING );
    CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
    CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
    CREATE VHOST edge stops.example.com;
    CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
    CREATE HTTP ENDPOINT other_ingress ON edge PATH '/other';
    CREATE RELAY a SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY b SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY c SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY m SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY failed SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY sa SCHEMA rec UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
";

fn schedule(name: &str, shape: &str) -> DomainSchedule {
    let source = format!("{BASE}{shape}");
    let (domain, models) = example_graph_models(name, &source);
    DomainSchedule::new(
        domain,
        models
            .into_iter()
            .map(|model| ScheduledNode::new(model, SchemaFingerprint::from_digest([0; 32]))),
        Vec::new(),
    )
}

fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::try_from(name).assured("the tests name their nodes validly"),
    )
}

fn relay(name: &str) -> RelayName {
    RelayName::try_from(name).assured("the tests name their relays validly")
}

fn ingestor(name: &str) -> IngestorName {
    IngestorName::try_from(name).assured("the tests name their ingestors validly")
}

/// An HTTP endpoint ingestor named `name` reading `endpoint` and delivering into `relay`.
fn ingestor_into(name: &str, endpoint: &str, relay: &str) -> String {
    format!(
        "CREATE HTTP ENDPOINT INGESTOR {name} FROM {endpoint} MODE NO ACK ON QUIESCE BUFFER MAX \
         SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec TO {relay} INHERIT ALL UNPARAMETRIZED \
         FLUSH IMMEDIATE;"
    )
}

#[test]
fn reingestors_stop_in_the_order_rows_flow_through_them_whatever_their_names() {
    let shape = format!(
        "{} CREATE REINGESTOR z_upstream FROM a TO b INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE; \
         CREATE JUNCTION between FROM b UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE; CREATE \
         REINGESTOR a_downstream FROM c TO m INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;",
        ingestor_into("intake", "ingress", "a"),
    );
    let existing = schedule("order", &shape);
    let gated = [
        node(ModelKind::Reingestor, "a_downstream"),
        node(ModelKind::Reingestor, "z_upstream"),
    ];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("a"), relay("c")]);

    assert_eq!(
        order.reingestors(),
        &[
            node(ModelKind::Reingestor, "z_upstream"),
            node(ModelKind::Reingestor, "a_downstream"),
        ],
        "the reingestor whose rows reach the other one stops first"
    );
}

#[test]
fn only_the_reingestors_the_swap_replaces_or_moves_are_ordered() {
    let shape = "CREATE REINGESTOR kept FROM a TO b INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE; \
                 CREATE REINGESTOR replaced FROM b TO c INHERIT ALL UNPARAMETRIZED FLUSH \
                 IMMEDIATE;";
    let existing = schedule("selection", shape);
    let gated = [node(ModelKind::Reingestor, "replaced")];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("b")]);

    assert_eq!(
        order.reingestors(),
        &[node(ModelKind::Reingestor, "replaced")]
    );
}

#[test]
fn an_ingestor_whose_rows_reach_a_held_relay_through_running_nodes_stops_before_the_holds() {
    let shape = format!(
        "{} {} CREATE JUNCTION forward FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE; \
         CREATE JUNCTION replaced FROM b UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;",
        ingestor_into("upstream", "ingress", "a"),
        ingestor_into("elsewhere", "other_ingress", "m"),
    );
    let existing = schedule("reach", &shape);
    let gated = [node(ModelKind::Junction, "replaced")];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("b")]);

    assert!(
        order.stops_before_holds(&ingestor("upstream")),
        "its rows reach the held relay through the junction that keeps running"
    );
    assert!(
        !order.stops_before_holds(&ingestor("elsewhere")),
        "its rows reach no held relay, so its intake ends no sooner than today"
    );
}

#[test]
fn an_error_route_carries_rows_toward_a_held_relay() {
    let shape = format!(
        "{} CREATE JUNCTION checked FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE ON ANY \
         ERROR SEND TO failed SET k = input.k, v = input.v; CREATE JUNCTION replaced FROM failed \
         UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;",
        ingestor_into("upstream", "ingress", "a"),
    );
    let existing = schedule("error_route", &shape);
    let gated = [node(ModelKind::Junction, "replaced")];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("failed")]);

    assert!(order.stops_before_holds(&ingestor("upstream")));
}

#[test]
fn a_correlation_timeout_carries_only_its_own_sides_rows_toward_a_held_relay() {
    let shape = format!(
        "{} {} CREATE CORRELATOR pairs LEFT FROM a RIGHT FROM b CORRELATE BY SCHEMA rec_key LEFT \
         INHERIT k RIGHT INHERIT k MATCH EARLIEST MAX TIME 30s ON CORRELATION TIMEOUT SEND TO \
         failed, DROP UNPARAMETRIZED TO c SET k = left.k, v = right.v FLUSH IMMEDIATE; CREATE \
         JUNCTION replaced FROM failed UNPARAMETRIZED TO m INHERIT ALL FLUSH IMMEDIATE;",
        ingestor_into("left_feed", "ingress", "a"),
        ingestor_into("right_feed", "other_ingress", "b"),
    );
    let existing = schedule("correlation_timeout", &shape);
    let gated = [node(ModelKind::Junction, "replaced")];

    let timeout_held = SwapStopOrder::plan(&existing, &gated, &[relay("failed")]);
    let output_held = SwapStopOrder::plan(&existing, &gated, &[relay("c")]);

    assert!(
        timeout_held.stops_before_holds(&ingestor("left_feed")),
        "the left side's unmatched rows go to the held relay"
    );
    assert!(
        !timeout_held.stops_before_holds(&ingestor("right_feed")),
        "the right side's unmatched rows are dropped and its matched rows reach no held relay"
    );
    assert!(
        output_held.stops_before_holds(&ingestor("left_feed"))
            && output_held.stops_before_holds(&ingestor("right_feed")),
        "every matched pair carries rows of both sides into the correlator's route"
    );
}

#[test]
fn a_read_of_materialized_state_carries_no_rows_toward_a_held_relay() {
    let shape = format!(
        "{} CREATE GENERATOR sampler USING MATERIALIZED STATE sa EACH 1h UNPARAMETRIZED TO c SET \
         k = relay_state.sa.k, v = relay_state.sa.v FLUSH IMMEDIATE; CREATE JUNCTION replaced \
         FROM c UNPARAMETRIZED TO m INHERIT ALL FLUSH IMMEDIATE;",
        ingestor_into("state_writer", "ingress", "sa"),
    );
    let existing = schedule("state_read", &shape);
    let gated = [node(ModelKind::Junction, "replaced")];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("c")]);

    assert!(
        !order.stops_before_holds(&ingestor("state_writer")),
        "the generator reads the state the ingestor writes, so nothing the ingestor delivers \
         waits for the held relay the generator writes"
    );
}

#[test]
fn a_nodes_own_error_arm_carries_rows_toward_a_held_relay() {
    let shape = format!(
        "{} CREATE JUNCTION checked FROM a FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON \
         EVALUATION ERROR SEND TO failed SET k = input.k, v = input.v TO b INHERIT ALL FLUSH \
         IMMEDIATE; CREATE JUNCTION replaced FROM failed UNPARAMETRIZED TO c INHERIT ALL FLUSH \
         IMMEDIATE;",
        ingestor_into("upstream", "ingress", "a"),
    );
    let existing = schedule("own_error_arm", &shape);
    let gated = [node(ModelKind::Junction, "replaced")];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("failed")]);

    assert!(
        order.stops_before_holds(&ingestor("upstream")),
        "a row that fails before the junction's routes reaches the held relay through its own arm"
    );
}

#[test]
fn an_ingestors_own_error_arm_into_a_held_relay_stops_it_before_the_holds() {
    let shape = "CREATE HTTP ENDPOINT INGESTOR upstream FROM ingress MODE NO ACK ON QUIESCE \
                 BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec FILTER WHERE 10 / \
                 input.v > 0 ON EVALUATION ERROR SEND TO failed SET k = input.k, v = input.v TO a \
                 INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE; CREATE JUNCTION replaced FROM failed \
                 UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;";
    let existing = schedule("ingestor_own_error_arm", shape);
    let gated = [node(ModelKind::Junction, "replaced")];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("failed")]);

    assert!(order.stops_before_holds(&ingestor("upstream")));
}

#[test]
fn reingestors_linked_by_a_nodes_own_error_arm_stop_upstream_first_whatever_their_names() {
    let shape = "CREATE REINGESTOR z_upstream FROM a FILTER WHERE 10 / input.v > 0 ON EVALUATION \
                 ERROR SEND TO failed SET k = input.k, v = input.v TO b INHERIT ALL \
                 UNPARAMETRIZED FLUSH IMMEDIATE; CREATE REINGESTOR a_downstream FROM failed TO m \
                 INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;";
    let existing = schedule("own_error_arm_order", shape);
    let gated = [
        node(ModelKind::Reingestor, "a_downstream"),
        node(ModelKind::Reingestor, "z_upstream"),
    ];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("a"), relay("failed")]);

    assert_eq!(
        order.reingestors(),
        &[
            node(ModelKind::Reingestor, "z_upstream"),
            node(ModelKind::Reingestor, "a_downstream"),
        ],
        "the failed rows z_upstream holds reach a_downstream's input as z_upstream stops"
    );
}

#[test]
fn what_an_ingestors_rows_reach_lies_behind_it_through_every_route_and_node() {
    let shape = format!(
        "{} {} CREATE JUNCTION checked FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE ON \
         ANY ERROR SEND TO failed SET k = input.k, v = input.v; CREATE REINGESTOR onward FROM b \
         TO c INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE; CREATE JUNCTION beside FROM m \
         UNPARAMETRIZED TO sa INHERIT ALL FLUSH IMMEDIATE;",
        ingestor_into("intake", "ingress", "a"),
        ingestor_into("elsewhere", "other_ingress", "m"),
    );
    let scheduled = schedule("behind", &shape);

    let behind = RecordFlow::of(&scheduled).downstream_of(&node(ModelKind::Ingestor, "intake"));

    let [a, b, c, failed] = ["a", "b", "c", "failed"].map(relay);
    assert_eq!(behind.relays, BTreeSet::from([&a, &b, &c, &failed]));
    assert_eq!(
        behind.readers,
        BTreeSet::from([
            node(ModelKind::Junction, "checked"),
            node(ModelKind::Reingestor, "onward"),
        ]),
        "the other ingestor and the junction that only it feeds lie elsewhere"
    );
}
