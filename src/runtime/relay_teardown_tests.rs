//! What the relays of a running domain do with rows while the node takes the domain down.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that a teardown ends although several parts still send on what they hold, and
//!   that a relay's materialized state holds every row the relay took and the source of any other
//!   row hears that it was not processed.
//! - **Depends on.** The production teardown of a node's executions and the graph the runtime's
//!   fixtures run on one node.
//! - **Must not know.** How a stop drains a domain before its teardown, or how one kind of part
//!   ends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::{Timestamp, Unit};
use nervix_primitives::time::timeout;

use super::{materialized_state::MaterializedRelayStateRead, running_graph::RunningGraph, *};
use crate::runtime_schema::{RuntimeValue, test_runtime_row};

/// Far longer than taking a few idle parts down takes, and far shorter than the hour each junction
/// below rests its rows.
const TEARDOWN_BOUND: Duration = Duration::from_secs(30);

fn row() -> RuntimeRow {
    test_runtime_row([("k".to_string(), RuntimeValue::String("row".to_string()))])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(1))
}

/// Takes the graph down while its parts still hold rows, as a node does that rebuilds a domain it
/// did not drain. Every part sends on what it holds before it ends.
async fn take_down(graph: &RunningGraph) {
    let runtime = &graph.runtime;
    let stop = Box::pin(
        runtime.stop_domain_executions(runtime.emitter_finish_deadline(), ExecutionsStop::Save),
    );
    timeout(TEARDOWN_BOUND, stop)
        .await
        .expect("no part waits for a relay whose readers have ended");
}

/// Two junctions send on the row they hold as they end, into a relay that has room for one of them
/// and whose reader may have ended before. Neither waits for that reader: the source hears that
/// its row was not processed, and sends it again.
#[nervix_primitives::test]
async fn parts_that_send_on_what_they_hold_as_they_end_hold_up_no_teardown() {
    let graph = RunningGraph::start(
        "two writers",
        "
        CREATE UNPACED DOMAIN two_writers;
        CREATE SCHEMA rec ( k STRING );
        CREATE RELAY entered SCHEMA rec UNPARAMETRIZED;
        CREATE RELAY passed SCHEMA rec UNPARAMETRIZED;
        CREATE JUNCTION left_way FROM entered UNPARAMETRIZED
          TO passed INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
        CREATE JUNCTION right_way FROM entered UNPARAMETRIZED
          TO passed INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
        CREATE CLIENT CONSUMER EMITTER audit FROM passed
          TO SCHEMA rec MODE ACK SEQUENTIAL ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s
          INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
        ",
    )
    .await;
    let source = graph.enter("entered", row()).await;

    take_down(&graph).await;

    assert_eq!(
        source_answer(source).await,
        AckOutcome::NoAck("relay service lifetime ended".to_string())
    );
}

/// The one state an unparametrized materialized relay of the graph keeps.
fn state_of(graph: &RunningGraph, relay: &str) -> MaterializedRelayStateRead {
    let relay = named::<RelayName>(relay);
    let routing = graph.routing();
    let states = routing
        .materialized_stream_reads
        .get(&relay)
        .expect("the graph declares a materialized relay of this name")
        .unit_states(Unit::SINGLE);
    let [state] = <[MaterializedRelayStateRead; 1]>::try_from(states)
        .expect("a relay without branches keeps one state");
    state
}

/// The task that keeps a relay's materialized state reads every row the relay took before it ends,
/// however close behind the row the teardown comes. The row a junction sends on as it ends is not
/// taken by the next relay, whose state would miss it, so the source hears that it was not
/// processed.
#[nervix_primitives::test]
async fn a_relays_state_holds_every_row_the_relay_took_before_its_teardown() {
    let graph = RunningGraph::start(
        "materialized chain",
        "
        CREATE UNPACED DOMAIN materialized_chain;
        CREATE SCHEMA rec ( k STRING );
        CREATE RELAY entered SCHEMA rec UNPARAMETRIZED
          WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE RELAY passed SCHEMA rec UNPARAMETRIZED
          WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE JUNCTION pass_on FROM entered UNPARAMETRIZED
          TO passed INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
        ",
    )
    .await;
    let entered = state_of(&graph, "entered");
    let passed = state_of(&graph, "passed");
    let source = graph.enter("entered", row()).await;

    take_down(&graph).await;

    let kept = entered
        .record(&None)
        .expect("the relay took the row before the teardown");
    assert_eq!(
        row_value(&kept.row, "k"),
        Some(RuntimeValue::String("row".to_string()))
    );
    assert!(passed.record(&None).is_none());
    assert_eq!(
        source_answer(source).await,
        AckOutcome::NoAck("relay service lifetime ended".to_string())
    );
}
