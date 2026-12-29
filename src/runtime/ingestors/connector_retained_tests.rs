//! Input the ingestor host has in hand when a pause that retained payloads ends, and when the copy
//! of its unit stops.
//!
//! Layer: test harness.
//! - **Owns.** The order in which the production host delivers what a pause retained and what its
//!   loop read after it, for every kind of input a loop hands it, and what of that input the host
//!   leaves in the pause buffer for the next copy of the unit when this copy stops first.
//! - **Depends on.** The production ingestor host and the unfolding domain fixture of the data-path
//!   tests.
//! - **Must not know.** Broker drivers or the ingestor loops that call the host.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{IngestorPollAnswer, NoIngestHeaders};
use nervix_execution::CpuSemaphore;
use nervix_models::{IngestQuiesceMode, IngestQuiesceOverflow};

use super::{
    data_path_tests::{
        GROUPED_INTAKE, PACED_INTAKE, UnfoldingDomain, WAITING_INTAKE, quiesce_control,
        take_in_acknowledged, take_in_unacknowledged,
    },
    poll_tests::{arriving_intake, arriving_poll, message_of_user, observed_at, user_ids},
    *,
};
use crate::runtime::ingestor_quiesce::IngestorQuiesceCounters;

/// How long a test waits for what the host does next, on a loaded machine too.
const SOON: Duration = Duration::from_secs(10);

/// The rows 3 and 4, in the way a loop hands its host what it has read.
#[derive(Clone, Copy, Debug)]
enum InHand {
    /// One batch of a transport nothing is acknowledged to.
    Unacknowledged,
    /// One batch of a transport that waits for the acknowledgement of each payload.
    Acknowledged,
    /// One poll that enters the graph in two intake batches.
    Polled,
    /// One poll whose answer is decoded as it arrives.
    Arriving,
}

impl InHand {
    /// The rows as one batch of a transport.
    fn batch() -> Vec<IngestorIntakeMessage<'static>> {
        let payloads = [br#"{"user_id":3}"#, br#"{"user_id":4}"#];
        payloads
            .into_iter()
            .map(|payload| IngestorIntakeMessage {
                payload: payload.as_slice(),
                metadata: IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
            })
            .collect()
    }

    /// Hands the rows to `host`, and answers with the acknowledgement their transport waits for, if
    /// it waits for one.
    async fn take_in(
        self,
        host: &mut RuntimeIngestorHost,
    ) -> IngestorIntakeResult<Option<IngestorBatchAcknowledgement>> {
        match self {
            Self::Unacknowledged => host.intake_unacknowledged(Self::batch()).await?,
            Self::Acknowledged => {
                return host.intake_acknowledged(Self::batch()).await.map(Some);
            }
            Self::Polled => {
                let poll = IngestorPoll {
                    answer: IngestorPollAnswer::Messages(vec![
                        message_of_user(3),
                        message_of_user(4),
                    ]),
                    undecodable: Vec::new(),
                    dropped_header_values: 0,
                    observed_at: observed_at(),
                };
                host.intake_poll(poll, NonZeroUsize::MIN).await?;
            }
            Self::Arriving => {
                let parts: [&'static [u8]; 2] = [b"{\"user_id\":3}\n", b"{\"user_id\":4}"];
                host.intake_poll(arriving_poll(&parts, None), NonZeroUsize::MIN)
                    .await?;
            }
        }
        Ok(None)
    }
}

/// Waits until everything of a batch is acknowledged, if its transport waits for that. The graph
/// acknowledges the rows it was handed once its subscriber has taken them, and a pause that
/// retained them did so at once.
async fn acknowledged(acknowledgement: Option<IngestorBatchAcknowledgement>) {
    if let Some(mut acknowledgement) = acknowledgement {
        assert_eq!(
            acknowledgement.wait(SOON).await,
            IngestorAcknowledgementOutcome::Acknowledged
        );
    }
}

/// The quiesce of an ingestor that buffers at most `max_size` of what arrives during a pause.
fn buffering(fixture: &UnfoldingDomain, max_size: &str) -> Arc<IngestorQuiesceControl> {
    quiesce_control(
        fixture,
        IngestQuiesceMode::Buffer {
            max_size: max_size.to_string(),
            overflow: IngestQuiesceOverflow::DropNewest,
        },
    )
}

/// Has a pause of `quiesce` retain the rows 1 and 2 of `host`, and ends the pause.
async fn retain_two_rows(host: &mut RuntimeIngestorHost, quiesce: &IngestorQuiesceControl) {
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    for user_id in [1, 2] {
        take_in_unacknowledged(host, user_id)
            .await
            .expect("the pause retains the payload");
    }
    assert_eq!(quiesce.counters().buffered_records, 2);
    quiesce.release(IngestorQuiesceCause::EntityHold);
}

/// Has `host` deliver everything `quiesce` retains, as its loop does before it reads on.
async fn replay_everything(host: &mut RuntimeIngestorHost, quiesce: &IngestorQuiesceControl) {
    while host
        .replay_buffered()
        .await
        .expect("the graph takes what the pause retained")
    {
        nervix_primitives::task::consume_budget().await;
    }
    host.flush().await.expect("the replayed group flushes");
    assert_eq!(quiesce.counters(), IngestorQuiesceCounters::default());
}

/// A pause can end while the loop has input in hand that it read after everything the pause
/// retained. What the pause retained arrived first, so it goes first, however the input reaches the
/// graph and whether or not the unit leaves its rows in the open ingest group.
#[nervix_primitives::test]
async fn what_a_pause_retained_goes_ahead_of_input_in_hand_as_the_pause_ends() {
    for (input, intake) in [
        (InHand::Unacknowledged, WAITING_INTAKE),
        (InHand::Unacknowledged, GROUPED_INTAKE),
        (InHand::Acknowledged, WAITING_INTAKE),
        (InHand::Acknowledged, GROUPED_INTAKE),
        (InHand::Polled, PACED_INTAKE),
        (InHand::Arriving, arriving_intake("1KiB")),
    ] {
        let mut fixture = UnfoldingDomain::start().await;
        let quiesce = buffering(&fixture, "1MiB");
        let (_running, shutdown) = watch::channel(false);
        let mut host = fixture.host(quiesce.clone(), shutdown, intake).await;
        retain_two_rows(&mut host, &quiesce).await;

        let acknowledgement = input
            .take_in(&mut host)
            .await
            .expect("the graph takes the input");
        host.flush().await.expect("the open group flushes");
        replay_everything(&mut host, &quiesce).await;
        assert_eq!(
            fixture.delivered_user_ids(4).await,
            user_ids(1..=4),
            "{input:?}"
        );
        acknowledged(acknowledgement).await;
        assert_eq!(fixture.admitted_work(), 0, "{input:?}");
        fixture.finish().await;
    }
}

/// A pause can end while the host decides on the messages of an acknowledged batch one after the
/// other. One decision takes in all of them, so that none passes a message the pause retained
/// before it.
#[nervix_primitives::test]
async fn one_decision_takes_in_the_whole_of_an_acknowledged_batch() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = buffering(&fixture, "1MiB");
    let (_running, shutdown) = watch::channel(false);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, WAITING_INTAKE)
        .await;
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let decided = quiesce.observation();
    quiesce.release(IngestorQuiesceCause::EntityHold);

    let admitted = host.admit_acknowledged(InHand::batch(), &decided).await;
    assert!(
        admitted.is_empty(),
        "every message follows the one decision"
    );
    assert_eq!(quiesce.counters().buffered_records, 2);
    replay_everything(&mut host, &quiesce).await;
    assert_eq!(fixture.delivered_user_ids(2).await, user_ids(3..=4));
    fixture.finish().await;
}

/// What a unit has replayed waits in its open ingest group where the unit does not flush each
/// intake, and an acknowledged batch is always a group of its own. The open group goes first.
#[nervix_primitives::test]
async fn replayed_rows_go_ahead_of_the_acknowledged_batch_read_after_them() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = buffering(&fixture, "1MiB");
    let (_running, shutdown) = watch::channel(false);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, GROUPED_INTAKE)
        .await;
    retain_two_rows(&mut host, &quiesce).await;
    for _ in 0..2 {
        let replayed = host.replay_buffered().await;
        assert!(matches!(replayed, Ok(true)), "{replayed:?}");
    }
    assert_eq!(host.collector.len(), 2, "both rows wait in the open group");

    let mut acknowledgement = take_in_acknowledged(&mut host, 3)
        .await
        .expect("the graph takes the batch");
    host.flush().await.expect("the open group flushes");
    assert_eq!(fixture.delivered_user_ids(3).await, user_ids(1..=3));
    assert_eq!(
        acknowledgement.wait(SOON).await,
        IngestorAcknowledgementOutcome::Acknowledged
    );
    fixture.finish().await;
}

/// Every intake batch of a poll is an ingest group of its own, and so is each batch a pause
/// retained once it is replayed.
#[nervix_primitives::test]
async fn each_batch_a_paced_unit_replays_is_an_ingest_group_of_its_own() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = buffering(&fixture, "1MiB");
    let (_running, shutdown) = watch::channel(false);
    let mut host = fixture.host(quiesce.clone(), shutdown, PACED_INTAKE).await;
    retain_two_rows(&mut host, &quiesce).await;
    for user_id in 1..=2 {
        let replayed = host.replay_buffered().await;
        assert!(matches!(replayed, Ok(true)), "{replayed:?}");
        assert!(
            host.collector.is_empty(),
            "the batch of user {user_id} leaves its group as it is replayed"
        );
    }
    assert_eq!(fixture.delivered_user_ids(2).await, user_ids(1..=2));
    fixture.finish().await;
}

/// The host of a unit whose loop has `input` in hand, behind the two rows a pause retained, while
/// the replay of the first of them waits for the node's only data-path permit.
struct WaitingBehind {
    fixture: UnfoldingDomain,
    quiesce: Arc<IngestorQuiesceControl>,
    filled: FilledCpuPlace,
    stop: watch::Sender<bool>,
    looped: nervix_primitives::task::JoinHandle<
        IngestorIntakeResult<Option<IngestorBatchAcknowledgement>>,
    >,
}

impl WaitingBehind {
    async fn holding(input: InHand, intake: IngestorIntakePolicy) -> Self {
        let mut fixture = UnfoldingDomain::start().await;
        let quiesce = buffering(&fixture, "1MiB");
        let (stop, shutdown) = watch::channel(false);
        let mut host = fixture.host(quiesce.clone(), shutdown, intake).await;
        retain_two_rows(&mut host, &quiesce).await;
        let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
        let looped = nervix_primitives::task::spawn(async move { input.take_in(&mut host).await });
        fixture.reach_unfolding().await;
        Self {
            fixture,
            quiesce,
            filled,
            stop,
            looped,
        }
    }

    /// How the intake ended, which it does while the permit is still held. Input that a pause took
    /// over is acknowledged by then.
    async fn intake_ends(&mut self) -> IngestorIntakeResult<()> {
        let taken = nervix_primitives::time::timeout(SOON, &mut self.looped)
            .await
            .expect("the intake ends while the data-path permit is still held")
            .expect("the intake task does not panic");
        acknowledged(taken?).await;
        Ok(())
    }

    /// Frees the permit and starts the next copy of the unit, and checks that it delivers `rows`
    /// from what this copy left, in their order.
    async fn the_next_copy_delivers(
        self,
        intake: IngestorIntakePolicy,
        rows: std::ops::RangeInclusive<i64>,
    ) {
        let Self {
            mut fixture,
            quiesce,
            filled,
            ..
        } = self;
        filled.release().await;
        let (_running, shutdown) = watch::channel(false);
        let mut next = fixture.host(quiesce.clone(), shutdown, intake).await;
        replay_everything(&mut next, &quiesce).await;
        let expected = user_ids(rows);
        assert_eq!(fixture.delivered_user_ids(expected.len()).await, expected);
        assert_eq!(fixture.admitted_work(), 0);
        fixture.finish().await;
    }
}

/// A copy can stop while input it has in hand waits behind what a pause retained. No transport
/// presents unacknowledged input again, so the input joins what is retained, behind it, and the
/// next copy delivers all of it.
#[nervix_primitives::test]
async fn a_stop_leaves_unacknowledged_input_in_hand_behind_what_a_pause_retained() {
    for (input, intake) in [
        (InHand::Unacknowledged, WAITING_INTAKE),
        (InHand::Polled, PACED_INTAKE),
    ] {
        let mut waiting = WaitingBehind::holding(input, intake).await;
        waiting.stop.send_replace(true);
        let taken = waiting.intake_ends().await;
        assert!(
            matches!(taken, Ok(())),
            "{input:?} is taken over, as during a pause: {taken:?}"
        );
        assert_eq!(waiting.quiesce.counters().dropped_total, 0, "{input:?}");
        waiting.the_next_copy_delivers(intake, 1..=4).await;
    }
}

/// The transport of an acknowledged batch presents it again until it is confirmed. A stop therefore
/// leaves the batch unconfirmed, and keeps nothing of it, while it waits behind what a pause
/// retained.
#[nervix_primitives::test]
async fn a_stop_leaves_an_acknowledged_batch_in_hand_to_its_transport() {
    let mut waiting = WaitingBehind::holding(InHand::Acknowledged, WAITING_INTAKE).await;
    waiting.stop.send_replace(true);
    let stopped = waiting
        .intake_ends()
        .await
        .expect_err("the stop ends the intake");
    assert!(stopped.current_context().stopped(), "{stopped:#}");
    assert_eq!(waiting.quiesce.counters().buffered_records, 2);
    waiting.the_next_copy_delivers(WAITING_INTAKE, 1..=2).await;
}

/// A new pause can begin while input waits behind what an earlier one retained. It retains that
/// input too, behind the rest.
#[nervix_primitives::test]
async fn a_new_pause_retains_input_in_hand_behind_what_an_earlier_one_retained() {
    for (input, intake) in [
        (InHand::Unacknowledged, WAITING_INTAKE),
        (InHand::Acknowledged, WAITING_INTAKE),
        (InHand::Polled, PACED_INTAKE),
        (InHand::Arriving, arriving_intake("1KiB")),
    ] {
        let mut waiting = WaitingBehind::holding(input, intake).await;
        waiting.quiesce.engage(IngestorQuiesceCause::EntityHold);
        let taken = waiting.intake_ends().await;
        assert!(matches!(taken, Ok(())), "{input:?}: {taken:?}");
        assert_eq!(waiting.quiesce.counters().dropped_total, 0, "{input:?}");
        waiting.quiesce.release(IngestorQuiesceCause::EntityHold);
        waiting.the_next_copy_delivers(intake, 1..=4).await;
    }
}

/// A codec can decode one payload in pieces, whose messages move on as they are decoded. A copy
/// that stops between two pieces of unacknowledged input delivers the rest before it ends: no
/// transport presents the input again, and the next copy could not tell what is missing. Input the
/// copy had not begun to decode is left to the next one.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_stop_waits_for_the_rest_of_unacknowledged_input_it_began_to_decode() {
    for (input, intake) in [
        (InHand::Unacknowledged, WAITING_INTAKE),
        (InHand::Polled, PACED_INTAKE),
    ] {
        let mut fixture = UnfoldingDomain::start().await;
        let quiesce = buffering(&fixture, "1MiB");
        let (stop, shutdown) = watch::channel(false);
        let mut host = fixture.host(quiesce.clone(), shutdown, intake).await;
        let codec = host.codec.name.clone();
        let faults = &fixture.runtime.inner.fault_injection;
        faults.hold_payload_decoding(codec.clone(), 1);
        let mut looped = nervix_primitives::task::spawn(async move {
            let acknowledgement = input.take_in(&mut host).await?;
            // A copy's loop hands on its open group as it ends. That can hold the last row as well,
            // where the copy had decoded it by the time it saw the stop.
            host.flush().await?;
            Ok::<_, Report<IngestorIntakeError>>(acknowledgement)
        });
        nervix_primitives::time::timeout(SOON, faults.wait_for_payload_decoding_hold(&codec))
            .await
            .expect("the copy decodes the first message of the input");

        stop.send_replace(true);
        assert!(
            nervix_primitives::time::timeout(Duration::from_millis(200), &mut looped)
                .await
                .is_err(),
            "{input:?}: the copy ends only once it delivered what it began to decode"
        );
        faults.release_payload_decoding_hold(&codec);
        let taken = nervix_primitives::time::timeout(SOON, looped)
            .await
            .expect("the intake ends once the rest is decoded")
            .expect("the intake task does not panic");
        assert!(matches!(taken, Ok(None)), "{input:?}: {:?}", taken.err());

        let (_running, shutdown) = watch::channel(false);
        let mut next = fixture.host(quiesce.clone(), shutdown, intake).await;
        replay_everything(&mut next, &quiesce).await;
        assert_eq!(
            fixture.delivered_user_ids(2).await,
            user_ids(3..=4),
            "{input:?}"
        );
        assert_eq!(fixture.admitted_work(), 0, "{input:?}");
        fixture.finish().await;
    }
}

/// A copy can also stop while unacknowledged input waits for a data-path permit of its own. The
/// buffer takes it over within its `MAX SIZE`, and the next copy delivers it. Input that does not
/// fit is dropped and counted, as during a pause.
#[nervix_primitives::test]
async fn a_stop_leaves_an_unacknowledged_batch_that_waits_for_its_permit_to_the_next_copy() {
    for (max_size, delivered) in [("1MiB", true), ("8B", false)] {
        let mut fixture = UnfoldingDomain::start().await;
        let quiesce = buffering(&fixture, max_size);
        let (stop, shutdown) = watch::channel(false);
        let mut host = fixture
            .host(quiesce.clone(), shutdown, WAITING_INTAKE)
            .await;
        let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
        let looped =
            nervix_primitives::task::spawn(
                async move { take_in_unacknowledged(&mut host, 7).await },
            );
        fixture.reach_unfolding().await;
        stop.send_replace(true);
        let taken = nervix_primitives::time::timeout(SOON, looped)
            .await
            .expect("the stop ends the wait while the data-path permit is still held")
            .expect("the intake task does not panic");
        assert!(matches!(taken, Ok(())), "{max_size}: {taken:?}");
        assert_eq!(fixture.admitted_work(), 0, "{max_size}");
        filled.release().await;

        let counters = quiesce.counters();
        assert_eq!(
            counters.buffered_records,
            usize::from(delivered),
            "{max_size}"
        );
        assert_eq!(counters.dropped_total, u64::from(!delivered), "{max_size}");
        if delivered {
            let (_running, shutdown) = watch::channel(false);
            let mut next = fixture
                .host(quiesce.clone(), shutdown, WAITING_INTAKE)
                .await;
            replay_everything(&mut next, &quiesce).await;
            assert_eq!(fixture.delivered_user_ids(1).await, user_ids(7..=7));
        }
        fixture.finish().await;
    }
}

/// A suspension (`OwnershipHandoff`, `Shutdown`, `DomainStop`) that begins while an earlier pause
/// still retains payloads must never let input already in hand jump ahead of those retained
/// payloads. Under a buffering mode the in-hand input joins the buffer behind them so a cancelled
/// operation replays everything in arrival order.
#[nervix_primitives::test]
async fn a_suspension_retains_input_in_hand_behind_what_an_earlier_pause_retained() {
    for cause in [
        IngestorQuiesceCause::OwnershipHandoff,
        IngestorQuiesceCause::Shutdown,
        IngestorQuiesceCause::DomainStop,
    ] {
        for (input, intake) in [
            (InHand::Unacknowledged, WAITING_INTAKE),
            (InHand::Acknowledged, WAITING_INTAKE),
            (InHand::Polled, PACED_INTAKE),
            (InHand::Arriving, arriving_intake("1KiB")),
        ] {
            let mut waiting = WaitingBehind::holding(input, intake).await;
            waiting.quiesce.engage(cause);
            let taken = waiting.intake_ends().await;
            assert!(matches!(taken, Ok(())), "{cause:?} {input:?}: {taken:?}");
            assert_eq!(
                waiting.quiesce.counters().dropped_total,
                0,
                "{cause:?} {input:?}"
            );
            waiting.quiesce.release(cause);
            waiting.the_next_copy_delivers(intake, 1..=4).await;
        }
    }
}

/// A departing unit (`DepartingUnit`) drains while the graph's relays are still open, so it
/// replays any records an earlier pause kept ahead of input already in hand, leaving zero retained
/// records behind when the unit retires.
#[nervix_primitives::test]
async fn a_departing_unit_replays_retained_records_ahead_of_input_in_hand() {
    for (input, intake) in [
        (InHand::Unacknowledged, WAITING_INTAKE),
        (InHand::Acknowledged, WAITING_INTAKE),
        (InHand::Polled, PACED_INTAKE),
        (InHand::Arriving, arriving_intake("1KiB")),
    ] {
        let mut fixture = UnfoldingDomain::start().await;
        let quiesce = buffering(&fixture, "1MiB");
        let (_running, shutdown) = watch::channel(false);
        let mut host = fixture.host(quiesce.clone(), shutdown, intake).await;
        retain_two_rows(&mut host, &quiesce).await;
        quiesce.engage(IngestorQuiesceCause::DepartingUnit);

        let acknowledgement = input
            .take_in(&mut host)
            .await
            .expect("the departing unit drains retained records and input in hand");
        host.flush().await.expect("the open group flushes");
        assert_eq!(
            fixture.delivered_user_ids(4).await,
            user_ids(1..=4),
            "{input:?}"
        );
        acknowledged(acknowledgement).await;
        assert_eq!(
            quiesce.counters(),
            IngestorQuiesceCounters::default(),
            "{input:?}: nothing remains buffered or dropped"
        );
        fixture.finish().await;
    }
}

/// When a copy has already been told to stop before a batch or poll slice begins to decode, it
/// must not start decoding it even when a schemaful codec could finish synchronously: unacknowledged
/// input goes to the pause buffer for the next copy, and acknowledged input ends as stopped so its
/// transport presents it again.
#[nervix_primitives::test]
async fn a_stop_already_in_effect_leaves_unstarted_input_to_the_next_copy() {
    use crate::runtime::ingestors::endpoint::tests::event_wire_format;

    for (input, intake, expected_buffered) in [
        (InHand::Unacknowledged, WAITING_INTAKE, 1),
        (InHand::Polled, PACED_INTAKE, 2),
    ] {
        let mut fixture = UnfoldingDomain::start_with_format(event_wire_format()).await;
        let quiesce = buffering(&fixture, "1MiB");
        let (stop, shutdown) = watch::channel(true);
        let mut host = fixture.host(quiesce.clone(), shutdown, intake).await;

        let taken = input.take_in(&mut host).await;
        assert!(matches!(taken, Ok(None)), "{input:?}: {:?}", taken.err());
        drop(host);
        drop(stop);
        assert_eq!(
            quiesce.counters().buffered_records,
            expected_buffered,
            "{input:?}: unstarted input must be buffered for the next copy"
        );
        assert_eq!(fixture.admitted_work(), 0, "{input:?}");

        let (_running, shutdown) = watch::channel(false);
        let mut next = fixture.host(quiesce.clone(), shutdown, intake).await;
        replay_everything(&mut next, &quiesce).await;
        assert_eq!(
            fixture.delivered_user_ids(2).await,
            user_ids(3..=4),
            "{input:?}"
        );
        fixture.finish().await;
    }

    let mut fixture = UnfoldingDomain::start_with_format(event_wire_format()).await;
    let quiesce = buffering(&fixture, "1MiB");
    let (_stop, shutdown) = watch::channel(true);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, WAITING_INTAKE)
        .await;
    let Err(stopped) = InHand::Acknowledged.take_in(&mut host).await else {
        panic!("an already-stopped copy refuses unstarted acknowledged input");
    };
    assert!(stopped.current_context().stopped(), "{stopped:#}");
    assert_eq!(quiesce.counters().buffered_records, 0);
    assert_eq!(fixture.admitted_work(), 0);
    fixture.finish().await;
}
