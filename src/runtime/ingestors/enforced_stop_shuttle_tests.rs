//! An enforced stop of its domain meeting a composed unit under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that the teardown of an enforced stop ends a unit wherever its source
//!   is with a payload in hand, although nothing else ends what the payload waits for: the unit
//!   closes its connector, nothing of the payload stays counted among the unit's work, and no row
//!   of it enters the graph afterwards.
//! - **Depends on.** The production composition path, broker loop, ingestor host, quiesce control
//!   and teardown of a domain's ingestors, the composing-node fixture, the scripted connectors and
//!   Shuttle.
//! - **Must not know.** Broker drivers, relays, or the owner that carries the stop.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector_fake::{FakeIngestor, FakeIngestorEntity, FakeKafkaTopic, FakeNatsSubject};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{IngestQuiesceMode, IngestQuiesceOverflow};

use super::{
    super::*,
    composition::BrokerLoop,
    composition_fixture::{ComposingNode, FakeMode, FakeStartPlan, message},
    composition_shuttle_tests::unit_work,
};
use crate::runtime::test_fixtures::let_the_raced_work_go_on;

/// How many turns the check gives the unit to retain the payload.
const RETAINING_TURNS: usize = 1024;

/// How the unit came by the payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Payload {
    /// Its transport delivers it as the stop begins.
    Read,
    /// A pause retained it, and ends as the stop begins.
    Retained,
}

impl Payload {
    /// The quiesce mode the unit's statement declares for this payload.
    fn quiesce_mode(self) -> IngestQuiesceMode {
        match self {
            Self::Read => IngestQuiesceMode::Suspend,
            Self::Retained => IngestQuiesceMode::Buffer {
                max_size: "1MiB".to_string(),
                overflow: IngestQuiesceOverflow::DropOldest,
            },
        }
    }
}

/// A unit of `E`, composed and hosted through the production path, comes by one payload as
/// `payload` says, and its route takes no row, so nothing but the unit's cut ends the wait of the
/// payload's row. An enforced stop then tears the domain's ingestors down.
fn an_enforced_stop_meets_a_unit_with_a_payload<E: FakeIngestorEntity>(
    mode: FakeMode,
    payload: Payload,
) {
    shuttle::future::block_on(async move {
        let mut node = ComposingNode::resolving().await;
        let quiesce = node.quiesce(payload.quiesce_mode());
        let work = unit_work(&node);
        let places = node.occupy_route();
        let (messages, receiver) = mpsc::channel(1);
        let connector = FakeIngestor::new(receiver);
        let observations = connector.observations.clone();
        let plan = FakeStartPlan::<E, BrokerLoop>::opening(connector).in_mode(mode);
        let start = node.compose(plan).await;
        if payload == Payload::Retained {
            quiesce.engage(IngestorQuiesceCause::EntityHold);
        }
        node.run_hosted::<FakeStartPlan<E, BrokerLoop>>(start, quiesce.clone());
        messages
            .send(message(1))
            .await
            .assured("the unit keeps its transport until the stop ends it");
        if payload == Payload::Retained {
            let mut turns = 0;
            while quiesce.counters().buffered_records == 0 {
                nervix_primitives::task::consume_budget().await;
                turns += 1;
                assert!(turns < RETAINING_TURNS, "the pause retains the payload");
                nervix_primitives::task::yield_now().await;
            }
            quiesce.release(IngestorQuiesceCause::EntityHold);
        }

        let_the_raced_work_go_on().await;
        node.end_by_an_enforced_stop();
        node.runtime
            .stop_domain_ingestors(
                &node.domain,
                RouteStop::Now,
                node.runtime.graceful_task_stop(),
            )
            .await;

        assert_eq!(
            observations.lock().closes,
            1,
            "the stopped unit closed its connector: {payload:?}"
        );
        assert_eq!(
            work.admitted_work(),
            0,
            "a payload the stop cut stayed in hand: {payload:?}"
        );
        drop(places);
        nervix_primitives::task::yield_now().await;
        assert!(
            node.delivered_now().is_empty(),
            "a row of a payload the stop cut entered the graph afterwards: {payload:?}"
        );
        drop(messages);
    });
}

fn explore<E: FakeIngestorEntity>(mode: FakeMode, payload: Payload) {
    check_random(
        move || an_enforced_stop_meets_a_unit_with_a_payload::<E>(mode, payload),
        100,
    );
    check_pct(
        move || an_enforced_stop_meets_a_unit_with_a_payload::<E>(mode, payload),
        100,
        3,
    );
}

/// What a unit read, whether its transport waits for an acknowledgement of it or not.
#[test]
fn shuttle_an_enforced_stop_ends_a_composed_unit_with_a_payload_it_read() {
    explore::<FakeNatsSubject>(FakeMode::NoAck, Payload::Read);
    explore::<FakeKafkaTopic>(FakeMode::AckSequential, Payload::Read);
}

/// What a pause retained, which the unit delivers again once the pause ends.
#[test]
fn shuttle_an_enforced_stop_ends_a_composed_unit_with_a_payload_a_pause_retained() {
    explore::<FakeNatsSubject>(FakeMode::NoAck, Payload::Retained);
}
