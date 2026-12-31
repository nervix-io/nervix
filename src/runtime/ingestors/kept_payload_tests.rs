//! What a pause kept for an ingestor unit, handed from the copy that kept it to the next one.
//!
//! Layer: test harness.
//! - **Owns.** The checks that everything a pause kept reaches the next copy of its unit, in the
//!   order it arrived and before what that copy reads itself: for every entity that buffers, when
//!   the pause ends while no copy runs, as it does at the deadline of a change's hold, and when a
//!   copy stops before it has delivered it. The checks that a drop and a stop, after which no next
//!   copy comes, count what an ended pause kept.
//! - **Depends on.** The production start and stop of a unit, its quiesce and its host loops, the
//!   holds of the entity gate, the reports of a drop and of a stop, the composing-node fixture and
//!   the scripted connectors.
//! - **Must not know.** Broker drivers, relays, the change that restarts an ingestor or a cluster.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector_fake::*;
use nervix_execution::CpuSemaphore;
use nervix_models::{
    DiscardedWorkKind, IngestQuiesceKind, IngestorEntityKind, StopCut, StopCutKind,
};

use super::{
    super::*,
    composition::{BrokerLoop, IngestorComposition, PacedLoop},
    composition_fixture::{
        ComposingNode, FakeMode, FakeStartPlan, UNTIL_RELEASED, byte_allowance, message, payload,
    },
};
use crate::runtime::{
    domain_stop::StopTeardown, entity_drop::DiscardedWorkCounts,
    ingestor_quiesce::IngestorQuiesceCounters,
};

/// How long a check waits for what the unit does next, on a loaded machine too.
const SOON: Duration = Duration::from_secs(10);

/// The payloads that arrive during the pause of a check. The next copy reads one more.
const KEPT: std::ops::RangeInclusive<u64> = 1..=3;

/// Every row the unit has delivered once the next copy has read its payload, in order.
const EVERYTHING: [i64; 4] = [1, 2, 3, 4];

/// A start plan of the unit of `E`, which acknowledges as `mode` says, and the sender of what its
/// transport delivers.
fn copy<E, L>(mode: FakeMode) -> (mpsc::Sender<FakeMessage>, FakeStartPlan<E, L>) {
    let (transport, delivered) = mpsc::channel(8);
    let plan = FakeStartPlan::opening(FakeIngestor::new(delivered))
        .in_mode(mode)
        .polled_every(
            "10ms"
                .parse()
                .assured("the fixture cadence is a positive duration"),
        );
    (transport, plan)
}

/// Has `transport` deliver the payload of each of `values`.
async fn arrive(transport: &mpsc::Sender<FakeMessage>, values: impl IntoIterator<Item = u64>) {
    for value in values {
        nervix_primitives::task::consume_budget().await;
        transport
            .send(message(value))
            .await
            .expect("the copy's connector keeps its transport");
    }
}

/// Waits until `reached` holds of the node.
async fn until(what: &str, reached: impl Fn() -> bool) {
    let waited = nervix_primitives::time::timeout(SOON, async {
        while !reached() {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::time::sleep(Duration::from_millis(1)).await;
        }
    });
    if waited.await.is_err() {
        panic!("the check waited too long until {what}");
    }
}

/// Waits until `quiesce` keeps every payload of [`KEPT`].
async fn until_all_are_kept(quiesce: &IngestorQuiesceControl) {
    until("the pause keeps every payload", || {
        quiesce.counters().buffered_records == KEPT.count()
    })
    .await;
}

/// The rows the unit has delivered once as many as [`EVERYTHING`] holds have arrived, or all there
/// are when they do not arrive soon.
async fn deliveries(node: &mut ComposingNode) -> Vec<i64> {
    let deadline = Instant::now()
        .checked_add(SOON)
        .assured("the monotonic clock represents the fixture's instants");
    let mut delivered = node.delivered_now();
    while delivered.len() < EVERYTHING.len() && Instant::now() < deadline {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::time::sleep(Duration::from_millis(1)).await;
        delivered.extend(node.delivered_now());
    }
    delivered
}

/// Pauses a copy of the unit of `E` on `node`, which keeps what arrives, stops it and ends the
/// pause. Returns the quiesce in which everything the pause kept waits for the next copy.
async fn kept_between_two_copies<E, L>(
    node: &ComposingNode,
    mode: FakeMode,
) -> Arc<IngestorQuiesceControl>
where
    E: FakeIngestorEntity,
    FakeStartPlan<E, L>: IngestorComposition,
{
    let (transport, plan) = copy::<E, L>(mode);
    let quiesce = node.start_copy(plan).await;
    let hold = node.hold(UNTIL_RELEASED).await;
    arrive(&transport, KEPT).await;
    until_all_are_kept(&quiesce).await;
    node.stop_copy().await;

    hold.end().await;
    assert!(!quiesce.is_quiesced(), "{} {mode:?}", E::KIND);
    assert_eq!(
        quiesce.counters().buffered_records,
        KEPT.count(),
        "{} {mode:?}",
        E::KIND
    );
    quiesce
}

/// Has a pause of the unit of `E`, which acknowledges as `mode` says, end between two copies, and
/// starts the next copy. Returns the entity, for which that copy delivered everything.
async fn the_next_copy_delivers_what_a_pause_kept<E, L>(mode: FakeMode) -> IngestorEntityKind
where
    E: FakeIngestorEntity,
    FakeStartPlan<E, L>: IngestorComposition,
{
    let mut node = ComposingNode::buffering(Executor::default()).await;
    kept_between_two_copies::<E, L>(&node, mode).await;

    let (transport, plan) = copy::<E, L>(mode);
    arrive(&transport, [4]).await;
    let quiesce = node.start_copy(plan).await;
    assert_eq!(
        deliveries(&mut node).await,
        EVERYTHING,
        "{} {mode:?}",
        E::KIND
    );
    node.stop_copy().await;
    assert!(node.delivered_now().is_empty(), "{} {mode:?}", E::KIND);
    assert_eq!(
        quiesce.counters(),
        IngestorQuiesceCounters::default(),
        "{} {mode:?}: nothing is kept any more, and nothing was dropped",
        E::KIND
    );
    E::KIND
}

/// What a pause keeps is the unit's, not only its copy's: when the pause ends while no copy runs,
/// the next copy delivers it, whichever entity that buffers the unit reads, and whether or not its
/// source waits for the acknowledgement of what the copy reads itself.
#[nervix_primitives::test]
async fn a_pause_that_ends_between_two_copies_leaves_what_it_kept_to_the_next_one() {
    use FakeMode::{AckSequential, NoAck};

    use self::the_next_copy_delivers_what_a_pause_kept as delivers;

    let checked = HashSet::from_iter([
        delivers::<FakeMqttTopic, BrokerLoop>(NoAck).await,
        delivers::<FakeMqttTopic, BrokerLoop>(AckSequential).await,
        delivers::<FakeNatsSubject, BrokerLoop>(NoAck).await,
        delivers::<FakeNatsStream, BrokerLoop>(AckSequential).await,
        delivers::<FakeRedisPubSub, BrokerLoop>(NoAck).await,
        delivers::<FakeZeroMqPull, BrokerLoop>(NoAck).await,
        delivers::<FakeSyslogListener, BrokerLoop>(NoAck).await,
        delivers::<FakeWebsocketsConnection, BrokerLoop>(NoAck).await,
        delivers::<FakeHttpRequest, PacedLoop>(NoAck).await,
        delivers::<FakePrometheusQuery, PacedLoop>(NoAck).await,
    ]);

    let buffering = IngestorEntityKind::all()
        .filter(|kind| {
            nervix_models::IngestorEntityCapabilities::of(*kind)
                .declared_quiesce(IngestQuiesceKind::Buffer)
                .is_some()
        })
        .collect::<HashSet<_>>();
    assert_eq!(
        checked, buffering,
        "the check covers every entity that buffers"
    );
}

/// A buffering pause can keep an admitted payload for the next copy. A payload that exceeds the
/// allowance is refused even while that pause is active.
#[nervix_primitives::test]
async fn a_buffering_pause_keeps_only_the_payload_that_the_allowance_admitted() {
    let mut node = ComposingNode::buffering(Executor::default()).await;
    let burst = payload(1)
        .len()
        .checked_add(1)
        .assured("the fixture's one-digit payload plus a byte fits usize");
    node.rate_limit = Some(byte_allowance(burst));
    let ingestor = node.ingestor();
    let refusals = node.runtime.inner.metrics.ingestor_rate_limit_counters(
        &node.domain,
        &ingestor.name,
        ingestor.unit,
        None,
        FakeNatsSubject::KIND,
    );
    let (transport, plan) = copy::<FakeNatsSubject, BrokerLoop>(FakeMode::NoAck);
    let quiesce = node.start_copy(plan).await;
    let hold = node.hold(UNTIL_RELEASED).await;
    arrive(&transport, [1, 2]).await;
    until(
        "the allowance refuses the second payload during the pause",
        || refusals.throttled.get() == 1,
    )
    .await;
    node.stop_copy().await;
    assert_eq!(quiesce.counters().buffered_records, 1);
    hold.end().await;

    let (_transport, plan) = copy::<FakeNatsSubject, BrokerLoop>(FakeMode::NoAck);
    node.start_copy(plan).await;
    let delivered = nervix_primitives::time::timeout(SOON, node.delivered(1))
        .await
        .expect("the next copy delivers the admitted payload");
    node.stop_copy().await;
    assert_eq!(delivered, [1]);
    assert!(node.delivered_now().is_empty());
    assert_eq!(refusals.throttled.get(), 1);
}

/// The hold of a change ends at its deadline, which can pass after one copy stopped and before the
/// next one starts. Only the pause ends then.
#[nervix_primitives::test(start_paused = true)]
async fn a_hold_that_reaches_its_deadline_between_two_copies_ends_only_the_pause() {
    const LIMIT: Duration = Duration::from_secs(20);

    let mut node = ComposingNode::buffering(Executor::default()).await;
    let (transport, plan) = copy::<FakeNatsSubject, BrokerLoop>(FakeMode::NoAck);
    let quiesce = node.start_copy(plan).await;
    node.hold(LIMIT).await;
    arrive(&transport, KEPT).await;
    until_all_are_kept(&quiesce).await;
    node.stop_copy().await;

    nervix_primitives::time::sleep(LIMIT).await;
    until("the hold has ended the pause", || !quiesce.is_quiesced()).await;
    assert_eq!(quiesce.counters().buffered_records, KEPT.count());

    let (transport, plan) = copy::<FakeNatsSubject, BrokerLoop>(FakeMode::NoAck);
    arrive(&transport, [4]).await;
    node.start_copy(plan).await;
    assert_eq!(deliveries(&mut node).await, EVERYTHING);
    node.stop_copy().await;
}

/// A copy delivers what a pause kept once the pause has ended, and it can stop before it has
/// delivered it: here the unfolding of the first payload waits for the only permit of the data
/// path. The payload and those behind it stay for the next copy.
#[nervix_primitives::test]
async fn a_copy_that_stops_before_it_delivered_what_a_pause_kept_leaves_it_to_the_next_one() {
    let executor = single_worker_executor();
    let mut node = ComposingNode::buffering(executor.clone()).await.unfolding();
    let (transport, plan) = copy::<FakeNatsSubject, BrokerLoop>(FakeMode::NoAck);
    let quiesce = node.start_copy(plan).await;
    let hold = node.hold(UNTIL_RELEASED).await;
    arrive(&transport, KEPT).await;
    until_all_are_kept(&quiesce).await;

    let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::DataPath).await;
    hold.end().await;
    // The unfolding of the retained payload waits behind the occupied data-path permit without
    // reserving its already-held raw bytes a second time.
    until("the first payload's unfolding waits for its permit", || {
        executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .waiting
            > 1
    })
    .await;
    node.stop_copy().await;
    assert_eq!(quiesce.counters().buffered_records, KEPT.count());

    let (transport, plan) = copy::<FakeNatsSubject, BrokerLoop>(FakeMode::NoAck);
    arrive(&transport, [4]).await;
    node.start_copy(plan).await;
    filled.release().await;
    assert_eq!(deliveries(&mut node).await, EVERYTHING);
    node.stop_copy().await;
    assert_eq!(quiesce.counters(), IngestorQuiesceCounters::default());
}

/// No next copy of a dropped ingestor starts. What an ended pause kept ends with the ingestor, and
/// the drop's report counts it.
#[nervix_primitives::test]
async fn a_drop_reports_what_an_ended_pause_kept() {
    let node = ComposingNode::buffering(Executor::default()).await;
    let quiesce =
        kept_between_two_copies::<FakeNatsSubject, BrokerLoop>(&node, FakeMode::NoAck).await;

    let released = node
        .runtime
        .end_dropped_ingestor(&node.domain, &node.ingestor().name)
        .await;

    let mut expected = DiscardedWorkCounts::default();
    expected.add(
        DiscardedWorkKind::RetainedPayloads,
        KEPT.count().arch_into(),
    );
    assert_eq!(released, expected);
    assert_eq!(quiesce.counters().buffered_records, 0);
    assert!(
        node.runtime
            .quiescent_ingestor_units(&node.domain)
            .is_empty(),
        "a dropped ingestor keeps no quiesce"
    );
}

/// No next copy starts in a stopped domain. What an ended pause kept is cut with the domain, and
/// the stop's report counts it.
#[nervix_primitives::test]
async fn a_stop_reports_what_an_ended_pause_kept() {
    let node = ComposingNode::buffering(Executor::default()).await;
    kept_between_two_copies::<FakeNatsSubject, BrokerLoop>(&node, FakeMode::NoAck).await;

    let completed = StopTeardown {
        start_version: 1,
        enforced: false,
    };
    let cuts = node.runtime.teardown_cuts(&node.domain, completed);

    let kept = StopCut {
        entity: NodeRef::new(ModelKind::Ingestor, &node.ingestor().name),
        kind: StopCutKind::IngestorPauseBuffer,
        items: KEPT.count().arch_into(),
    };
    assert_eq!(cuts.list(), [kept]);
}
