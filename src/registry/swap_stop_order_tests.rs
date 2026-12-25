use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use nervix_models::{
    DomainSchedule, IngestorName, ModelKind, ModelName, NodeRef, RelayName, ScheduledNode,
    SchemaFingerprint,
};

use super::{RecordFlow, SwapStopOrder, SwapStopStage};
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

/// A stage that holds the relays `holds` together and then stops the nodes `stops`.
fn stage<const HOLDS: usize, const STOPS: usize>(
    holds: [&str; HOLDS],
    stops: [NodeRef; STOPS],
) -> SwapStopStage {
    SwapStopStage {
        holds: holds.map(relay).into(),
        stops: stops.into(),
    }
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
        order.stages(),
        &[
            stage(["a"], [node(ModelKind::Reingestor, "z_upstream")]),
            stage(["c"], [node(ModelKind::Reingestor, "a_downstream")]),
        ],
        "the reingestor whose rows reach the other one stops first"
    );
}

#[test]
fn only_the_parts_the_swap_replaces_or_moves_stop() {
    let shape = "CREATE REINGESTOR kept FROM a TO b INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE; \
                 CREATE REINGESTOR replaced FROM b TO c INHERIT ALL UNPARAMETRIZED FLUSH \
                 IMMEDIATE;";
    let existing = schedule("selection", shape);
    let gated = [node(ModelKind::Reingestor, "replaced")];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("b")]);

    assert_eq!(
        order.stages(),
        &[stage(["b"], [node(ModelKind::Reingestor, "replaced")])]
    );
}

/// Two processors in a row, the first writing into the relay the second reads. Were that relay held
/// before the first one stops, what the first one holds would have nowhere to go.
#[rstest::rstest]
#[case::upstream_sorts_first("a_first", "z_later")]
#[case::upstream_sorts_last("z_first", "a_later")]
fn a_processor_stops_before_the_swap_holds_the_relay_it_writes_into(
    #[case] first: &str,
    #[case] later: &str,
) {
    let shape = format!(
        "CREATE JUNCTION {first} FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH EACH 1h MAX BATCH \
         SIZE 1MiB; CREATE DEDUPLICATOR {later} FROM b DEDUPLICATE ON SCHEMA rec_key INHERIT k MAX \
         TIME 60s UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;"
    );
    let existing = schedule("two_processors", &shape);
    let gated = [
        node(ModelKind::Deduplicator, later),
        node(ModelKind::Junction, first),
    ];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("a"), relay("b"), relay("c")]);

    assert_eq!(
        order.stages(),
        &[
            stage(["a"], [node(ModelKind::Junction, first)]),
            stage(["b"], [node(ModelKind::Deduplicator, later)]),
            stage(["c"], []),
        ],
        "a relay nobody reads comes last, after everything that writes into it stopped"
    );
}

#[test]
fn processors_and_reingestors_stop_in_one_order() {
    let shape = "CREATE REINGESTOR z_regroup FROM a TO b INHERIT ALL UNPARAMETRIZED FLUSH \
                 IMMEDIATE; CREATE JUNCTION m_between FROM b UNPARAMETRIZED TO c INHERIT ALL \
                 FLUSH IMMEDIATE; CREATE REINGESTOR a_onward FROM c TO m INHERIT ALL \
                 UNPARAMETRIZED FLUSH IMMEDIATE;";
    let existing = schedule("one_order", shape);
    let gated = [
        node(ModelKind::Junction, "m_between"),
        node(ModelKind::Reingestor, "a_onward"),
        node(ModelKind::Reingestor, "z_regroup"),
    ];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("a"), relay("b"), relay("c")]);

    assert_eq!(
        order.stages(),
        &[
            stage(["a"], [node(ModelKind::Reingestor, "z_regroup")]),
            stage(["b"], [node(ModelKind::Junction, "m_between")]),
            stage(["c"], [node(ModelKind::Reingestor, "a_onward")]),
        ]
    );
}

/// The swap moves the relay `b` and leaves its reader in place. What the relay's owner still hands
/// on goes through that reader into `a`, so `a` is held only after `b`.
#[test]
fn a_part_left_in_place_reads_a_held_relay_before_the_swap_holds_the_one_it_writes_into() {
    let shape = "CREATE JUNCTION kept FROM b UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE; \
                 CREATE JUNCTION replaced FROM a UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;";
    let existing = schedule("kept_reader", shape);
    let gated = [
        node(ModelKind::Junction, "replaced"),
        node(ModelKind::Relay, "b"),
    ];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("a"), relay("b")]);

    assert_eq!(order.stages(), &[stage(["b"], []), stage(["a"], [])]);
}

/// The swap holds neither the relay the junction writes into nor anything but one relay behind it.
/// The junction kept in between takes nothing more in once that relay is held, so the first
/// junction has to deliver before that too.
#[test]
fn a_part_stops_before_the_hold_of_a_relay_its_rows_reach_through_a_node_left_in_place() {
    let shape = "CREATE JUNCTION replaced FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH EACH 1h \
                 MAX BATCH SIZE 1MiB; CREATE JUNCTION kept FROM b UNPARAMETRIZED TO c INHERIT ALL \
                 FLUSH IMMEDIATE;";
    let existing = schedule("through_kept_node", shape);
    let gated = [
        node(ModelKind::Junction, "replaced"),
        node(ModelKind::Relay, "c"),
    ];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("a"), relay("c")]);

    assert_eq!(
        order.stages(),
        &[
            stage(["a"], [node(ModelKind::Junction, "replaced")]),
            stage(["c"], []),
        ]
    );
}

/// Nothing the swap holds can keep such a part from delivering, so it stops where the swap replaces
/// it, and its inputs go without a reader no longer than that takes.
#[test]
fn a_processor_or_emitter_whose_rows_reach_no_held_relay_has_no_stop_in_the_order() {
    let shape = format!(
        "{} CREATE JUNCTION replaced FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE; \
         CREATE CLIENT CONSUMER EMITTER out FROM m TO SCHEMA rec MODE ACK SEQUENTIAL ACK TIMEOUT \
         30s RETRY POLICY BACKOFF 100ms MAX 1s INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB \
         FLUSH EACH 10m MAX BATCH SIZE 1MiB ON ANY ERROR SEND TO c SET k = input.k, v = input.v;",
        ingestor_into("intake", "ingress", "m"),
    );
    let existing = schedule("no_way_to_a_hold", &shape);
    let gated = [
        node(ModelKind::Emitter, "out"),
        node(ModelKind::Junction, "replaced"),
    ];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("a"), relay("m")]);

    assert_eq!(order.stages(), &[stage(["a", "m"], [])]);
}

/// Rows travel from `a` into `m` both straight and through `b`. What `b` still hands on once it is
/// held needs `m` open, so `m` waits for the longer way, while `c`, which none of them leads into,
/// is held at once.
#[test]
fn relays_are_held_together_unless_rows_travel_from_one_into_another() {
    let shape = "CREATE JUNCTION straight FROM a UNPARAMETRIZED TO m INHERIT ALL FLUSH IMMEDIATE; \
                 CREATE JUNCTION first_half FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH \
                 IMMEDIATE; CREATE JUNCTION second_half FROM b UNPARAMETRIZED TO m INHERIT ALL \
                 FLUSH IMMEDIATE; CREATE JUNCTION apart FROM c UNPARAMETRIZED TO failed INHERIT \
                 ALL FLUSH IMMEDIATE;";
    let existing = schedule("two_ways", shape);

    let order = SwapStopOrder::plan(
        &existing,
        &[],
        &[relay("a"), relay("b"), relay("c"), relay("m")],
    );

    assert_eq!(
        order.stages(),
        &[stage(["a", "c"], []), stage(["b"], []), stage(["m"], [])]
    );
}

#[test]
fn a_processor_stops_before_the_hold_its_own_error_arm_or_correlation_timeout_leads_into() {
    let error_arm = "CREATE JUNCTION z_checked FROM a FILTER WHERE 10 / input.v > 0 \
                     UNPARAMETRIZED ON EVALUATION ERROR SEND TO failed SET k = input.k, v = \
                     input.v TO b INHERIT ALL FLUSH IMMEDIATE; CREATE JUNCTION a_reader FROM \
                     failed UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;";
    let existing = schedule("processor_own_error_arm", error_arm);
    let gated = [
        node(ModelKind::Junction, "a_reader"),
        node(ModelKind::Junction, "z_checked"),
    ];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("a"), relay("failed")]);

    assert_eq!(
        order.stages(),
        &[
            stage(["a"], [node(ModelKind::Junction, "z_checked")]),
            stage(["failed"], []),
        ],
        "a row that fails before z_checked's route reaches a_reader's input through the arm"
    );

    let timeout = "CREATE CORRELATOR z_pairs LEFT FROM a RIGHT FROM b CORRELATE BY SCHEMA rec_key \
                   LEFT INHERIT k RIGHT INHERIT k MATCH EARLIEST MAX TIME 30s ON CORRELATION \
                   TIMEOUT SEND TO failed, DROP UNPARAMETRIZED TO c SET k = left.k, v = right.v \
                   FLUSH IMMEDIATE; CREATE JUNCTION a_reader FROM failed UNPARAMETRIZED TO m \
                   INHERIT ALL FLUSH IMMEDIATE;";
    let existing = schedule("processor_correlation_timeout", timeout);
    let gated = [
        node(ModelKind::Correlator, "z_pairs"),
        node(ModelKind::Junction, "a_reader"),
    ];

    let order = SwapStopOrder::plan(
        &existing,
        &gated,
        &[relay("a"), relay("b"), relay("failed")],
    );

    assert_eq!(
        order.stages(),
        &[
            stage(["a", "b"], [node(ModelKind::Correlator, "z_pairs")]),
            stage(["failed"], []),
        ],
        "an unmatched left row of z_pairs reaches a_reader's input through the timeout"
    );
}

/// A source stops before every hold or under all of them, so none has a stop here. The generator
/// samples the state of `sa`, and no row of `sa` travels on into `a`, so nothing keeps the swap
/// from holding both at once.
#[test]
fn sources_have_no_stop_in_the_order() {
    let shape = format!(
        "{} CREATE GENERATOR sampler USING MATERIALIZED STATE sa EACH 1h UNPARAMETRIZED TO a SET \
         k = relay_state.sa.k, v = relay_state.sa.v FLUSH IMMEDIATE; CREATE JUNCTION forward FROM \
         a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE;",
        ingestor_into("intake", "ingress", "sa"),
    );
    let existing = schedule("sources", &shape);
    let gated = [
        node(ModelKind::Generator, "sampler"),
        node(ModelKind::Ingestor, "intake"),
    ];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("a"), relay("sa")]);

    assert_eq!(order.stages(), &[stage(["a", "sa"], [])]);
}

/// An emitter takes rows out of the domain, but its error arm writes them back into a relay, so it
/// stops before the swap holds that relay, whatever the names say.
#[test]
fn an_emitter_stops_before_the_swap_holds_the_relay_its_error_arm_writes_into() {
    let shape = format!(
        "{} CREATE CLIENT CONSUMER EMITTER z_out FROM m TO SCHEMA rec MODE ACK SEQUENTIAL ACK \
         TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE \
         1MiB FLUSH EACH 10m MAX BATCH SIZE 1MiB ON ANY ERROR SEND TO a SET k = input.k, v = \
         input.v; CREATE JUNCTION a_reader FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE;",
        ingestor_into("intake", "ingress", "m"),
    );
    let existing = schedule("emitter", &shape);
    let gated = [
        node(ModelKind::Junction, "a_reader"),
        node(ModelKind::Emitter, "z_out"),
    ];

    let order = SwapStopOrder::plan(&existing, &gated, &[relay("a"), relay("m")]);

    assert_eq!(
        order.stages(),
        &[
            stage(["m"], [node(ModelKind::Emitter, "z_out")]),
            stage(["a"], []),
        ]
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
        order.stages(),
        &[
            stage(["a"], [node(ModelKind::Reingestor, "z_upstream")]),
            stage(["failed"], [node(ModelKind::Reingestor, "a_downstream")]),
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
