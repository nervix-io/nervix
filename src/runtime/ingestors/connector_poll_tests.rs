//! A paced poll's messages, split into intake batches and taken in by the production ingestor host.
//!
//! Layer: test harness.
//! - **Owns.** The intake batches one poll splits into for a bound, and driving the production
//!   ingestor host's poll intake, with the intake a paced ingestor's host has, through polls larger
//!   and smaller than their bound.
//! - **Depends on.** The poll intake's batches, the production ingestor host and the unfolding
//!   domain fixture of the data-path tests.
//! - **Must not know.** Connector drivers or the paced loop that calls the host.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use async_trait::async_trait;
use nervix_connector::{IngestorPollAnswer, IngestorPollMessage, RetainedIngestHeaders};
use nervix_models::{IngestQuiesceMode, IngestQuiesceOverflow};

use super::{
    data_path_tests::{
        PACED_INTAKE, UnfoldingDomain, eventually, held_quiesce_control, ingest_bytes,
        quiesce_control,
    },
    poll::PollIntakeBatches,
    *,
};

/// The instant every poll of these tests observed.
pub(super) fn observed_at() -> Timestamp {
    Timestamp::from_unix_nanos(1)
}

/// The message `{"user_id":<user_id>}`.
pub(super) fn message_of_user(user_id: i64) -> IngestorPollMessage {
    IngestorPollMessage {
        payload: format!(r#"{{"user_id":{user_id}}}"#).into_bytes(),
        headers: RetainedIngestHeaders::none(),
        metadata: nervix_connector::RetainedIngestMetadata::none(0),
    }
}

/// The messages `{"user_id":<n>}` for each `n` from one through `count`, in that order.
fn messages_of_users(count: i64) -> Vec<IngestorPollMessage> {
    (1..=count).map(message_of_user).collect()
}

/// One poll that returned [`messages_of_users`] of `count`.
fn poll_of_users(count: i64) -> IngestorPoll {
    IngestorPoll {
        answer: IngestorPollAnswer::Messages(messages_of_users(count)),
        undecodable: Vec::new(),
        dropped_header_values: 0,
        observed_at: observed_at(),
    }
}

/// The payloads of each batch `count` messages split into for `bound`, batch by batch.
fn batches_of(count: i64, bound: usize) -> Vec<Vec<Vec<u8>>> {
    let bound = NonZeroUsize::new(bound).verified("every bound these tests use is nonzero");
    let mut batches = Vec::new();
    for payload in PollIntakeBatches::new(messages_of_users(count), bound, observed_at()) {
        assert_eq!(payload.observed_at(), observed_at());
        let mut payloads = Vec::new();
        for bytes in &payload.payloads {
            payloads.push(bytes.to_vec());
        }
        batches.push(payloads);
    }
    batches
}

/// The payloads of `range`'s messages, in order.
fn payloads_of(range: std::ops::RangeInclusive<i64>) -> Vec<Vec<u8>> {
    let mut payloads = Vec::new();
    for user_id in range {
        payloads.push(format!(r#"{{"user_id":{user_id}}}"#).into_bytes());
    }
    payloads
}

/// The `user_id`s of `range`, as the fixture's relay delivers them.
pub(super) fn user_ids(range: std::ops::RangeInclusive<i64>) -> Vec<Option<RuntimeValue>> {
    range
        .map(|user_id| Some(RuntimeValue::I64(user_id)))
        .collect()
}

#[test]
fn a_poll_splits_into_consecutive_batches_no_larger_than_its_bound() {
    assert_eq!(
        batches_of(5, 2),
        [payloads_of(1..=2), payloads_of(3..=4), payloads_of(5..=5)]
    );
    assert_eq!(
        batches_of(2048, 1024),
        [payloads_of(1..=1024), payloads_of(1025..=2048)]
    );
    assert_eq!(
        batches_of(3, 1),
        [payloads_of(1..=1), payloads_of(2..=2), payloads_of(3..=3)]
    );
}

#[test]
fn a_poll_within_its_bound_is_one_batch_and_an_empty_poll_is_none() {
    assert_eq!(batches_of(3, 3), [payloads_of(1..=3)]);
    assert_eq!(batches_of(3, 1024), [payloads_of(1..=3)]);
    assert!(batches_of(0, 2).is_empty());
}

/// A poll larger than its intake batch bound enters the graph one ingest group per batch: the host
/// flushes each batch's group before it takes in the next, and leaves only the last for its caller.
#[nervix_primitives::test]
async fn a_poll_larger_than_its_bound_leaves_only_its_last_batch_for_the_caller() {
    let mut fixture = UnfoldingDomain::start().await;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, PACED_INTAKE).await;
    let bound = NonZeroUsize::new(2).verified("two is a nonzero intake batch bound");

    let entered = host.intake_poll(poll_of_users(5), bound).await;
    assert!(
        matches!(
            entered,
            Ok(PollIntake {
                entered: true,
                arriving: None
            })
        ),
        "the poll's messages enter their groups: {entered:?}"
    );
    assert_eq!(
        host.collector.len(),
        1,
        "the groups of the first two batches flushed, and the last batch waits in its own"
    );
    host.flush()
        .await
        .expect("the group holding the last batch flushes");

    assert_eq!(fixture.delivered_user_ids(5).await, user_ids(1..=5));
    fixture.finish().await;
}

/// A poll no larger than its bound is one intake batch, which waits whole in one ingest group for
/// its caller's flush.
#[nervix_primitives::test]
async fn a_poll_within_its_bound_waits_whole_in_one_group() {
    let mut fixture = UnfoldingDomain::start().await;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, PACED_INTAKE).await;
    let bound = NonZeroUsize::new(3).verified("three is a nonzero intake batch bound");

    let entered = host.intake_poll(poll_of_users(3), bound).await;
    assert!(
        matches!(
            entered,
            Ok(PollIntake {
                entered: true,
                arriving: None
            })
        ),
        "the poll's messages enter their group: {entered:?}"
    );
    assert_eq!(host.collector.len(), 3);
    host.flush()
        .await
        .expect("the group holding the poll flushes");

    assert_eq!(fixture.delivered_user_ids(3).await, user_ids(1..=3));
    fixture.finish().await;
}

/// A poll that returned no message enters nothing and leaves no group to flush.
#[nervix_primitives::test]
async fn an_empty_poll_enters_nothing() {
    let mut fixture = UnfoldingDomain::start().await;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, PACED_INTAKE).await;

    let entered = host.intake_poll(poll_of_users(0), NonZeroUsize::MIN).await;
    assert!(
        matches!(
            entered,
            Ok(PollIntake {
                entered: false,
                arriving: None
            })
        ),
        "an empty poll enters no group: {entered:?}"
    );
    assert_eq!(host.collector.len(), 0);
    fixture.finish().await;
}

/// The body of an arriving answer under test: its parts in order, then what ends it.
struct ScriptedBody {
    parts: std::collections::VecDeque<&'static [u8]>,
    /// The failure that ends the body after its parts, or nothing for a body that ends cleanly.
    failure: Option<Report<nervix_connector::IngestorError>>,
}

#[async_trait]
impl nervix_connector::IngestorPollBody for ScriptedBody {
    async fn next_bytes(&mut self) -> nervix_connector::IngestorResult<Option<bytes::Bytes>> {
        if let Some(part) = self.parts.pop_front() {
            return Ok(Some(bytes::Bytes::from_static(part)));
        }
        match self.failure.take() {
            Some(failure) => Err(failure),
            None => Ok(None),
        }
    }
}

/// One poll whose answer arrives in `parts`, and ends with `failure` when one is given.
pub(super) fn arriving_poll(
    parts: &[&'static [u8]],
    failure: Option<Report<nervix_connector::IngestorError>>,
) -> IngestorPoll {
    IngestorPoll {
        answer: IngestorPollAnswer::Arriving(nervix_connector::ArrivingPollMessage {
            headers: RetainedIngestHeaders::none(),
            metadata: nervix_connector::ArrivingIngestMetadata::from_values(Vec::new()),
            body: Box::new(ScriptedBody {
                parts: parts.iter().copied().collect(),
                failure,
            }),
        }),
        undecodable: Vec::new(),
        dropped_header_values: 0,
        observed_at: observed_at(),
    }
}

/// The intake of a paced ingestor whose codec reads each answer value by value, with each value
/// bounded by `size`.
pub(super) fn arriving_intake(size: &str) -> IngestorIntakePolicy {
    PACED_INTAKE.bounding_values(Some(ValueLimit {
        clause: nervix_models::HTTP_MAX_BODY_SIZE_CLAUSE,
        size: size
            .parse()
            .verified("every limit these tests use is a valid size"),
    }))
}

/// An answer whose values arrive split across its parts enters the graph value by value, and the
/// poll ends once the answer was read to its end.
#[nervix_primitives::test]
async fn an_arriving_answer_enters_the_graph_value_by_value() {
    let mut fixture = UnfoldingDomain::start().await;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture
        .host(quiesce, shutdown, arriving_intake("1KiB"))
        .await;
    let parts: [&'static [u8]; 3] = [
        b"{\"user_id\":1}\n{\"user",
        b"_id\":2}\n",
        b"{\"user_id\":3}",
    ];

    let intake = host
        .intake_poll(arriving_poll(&parts, None), NonZeroUsize::MIN)
        .await
        .expect("the answer is taken in");

    assert!(intake.entered);
    assert!(
        matches!(intake.arriving, Some(ArrivingAnswerEnd::Read { bytes: 41 })),
        "{intake:?}"
    );
    host.flush()
        .await
        .expect("the group holding the last values flushes");
    assert_eq!(fixture.delivered_user_ids(3).await, user_ids(1..=3));
    fixture.finish().await;
}

/// A transport that fails before its answer ends fails the poll, and what was decoded before the
/// failure was taken in.
#[nervix_primitives::test]
async fn an_arriving_answer_that_breaks_keeps_what_arrived_before() {
    let mut fixture = UnfoldingDomain::start().await;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture
        .host(quiesce, shutdown, arriving_intake("1KiB"))
        .await;
    let broken = Report::new(nervix_connector::IngestorError::Read {
        connector: "fixture",
    });

    let intake = host
        .intake_poll(
            arriving_poll(&[b"{\"user_id\":1}\n{\"user_id\":"], Some(broken)),
            NonZeroUsize::MIN,
        )
        .await
        .expect("the answer is taken in");

    assert!(intake.entered);
    assert!(
        matches!(
            intake.arriving,
            Some(ArrivingAnswerEnd::Failed { bytes: 25, .. })
        ),
        "{intake:?}"
    );
    host.flush()
        .await
        .expect("the group holding the value before the failure flushes");
    assert_eq!(fixture.delivered_user_ids(1).await, user_ids(1..=1));
    fixture.finish().await;
}

/// A value larger than its limit ends the answer there as a decode rejection, after the values
/// before it, and the poll itself was read.
#[nervix_primitives::test]
async fn an_arriving_value_larger_than_its_limit_is_a_decode_rejection_of_the_answer() {
    let mut fixture = UnfoldingDomain::start().await;
    let mut errors = fixture.runtime.events().subscribe();
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture
        .host(quiesce, shutdown, arriving_intake("16B"))
        .await;

    let intake = host
        .intake_poll(
            arriving_poll(
                &[b"{\"user_id\":1}\n{\"user_id\":12345678901}\n{\"user_id\":3}\n"],
                None,
            ),
            NonZeroUsize::MIN,
        )
        .await
        .expect("the answer is taken in");

    assert!(intake.entered);
    assert!(
        matches!(intake.arriving, Some(ArrivingAnswerEnd::Read { .. })),
        "a refused value does not fail the poll: {intake:?}"
    );
    host.flush()
        .await
        .expect("the group holding the value before the refusal flushes");
    assert_eq!(fixture.delivered_user_ids(1).await, user_ids(1..=1));
    let event = nervix_primitives::time::timeout(Duration::from_secs(10), errors.recv())
        .await
        .expect("the runtime reports the rejection")
        .expect("the event bus keeps its subscriber");
    let RuntimeEvent::Error(event) = event;
    assert!(
        event
            .message
            .contains("read a value larger than MAX BODY SIZE 16B (input value 1)"),
        "{}",
        event.message
    );
    fixture.finish().await;
}

/// While a pause that retains payloads holds the ingestor, an arriving answer is read whole into
/// its buffer when it fits, and one that could never fit is dropped and counted.
#[nervix_primitives::test]
async fn a_buffer_pause_retains_an_arriving_answer_whole_or_drops_one_that_cannot_fit() {
    let mut fixture = UnfoldingDomain::start().await;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = quiesce_control(
        &fixture,
        IngestQuiesceMode::Buffer {
            max_size: "32B".to_string(),
            overflow: IngestQuiesceOverflow::DropNewest,
        },
    );
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, arriving_intake("1KiB"))
        .await;

    let kept = host
        .intake_poll(
            arriving_poll(&[b"{\"user_id\":1}\n", b"{\"user_id\":2}"], None),
            NonZeroUsize::MIN,
        )
        .await
        .expect("the answer is taken in");
    assert!(!kept.entered);
    assert!(
        matches!(kept.arriving, Some(ArrivingAnswerEnd::Read { bytes: 27 })),
        "{kept:?}"
    );
    assert_eq!(quiesce.counters().buffered_records, 1);

    let too_large = host
        .intake_poll(
            arriving_poll(
                &[b"{\"user_id\":3}\n{\"user_id\":4}\n", b"{\"user_id\":5}"],
                None,
            ),
            NonZeroUsize::MIN,
        )
        .await
        .expect("the answer is taken in");
    assert!(
        matches!(
            too_large.arriving,
            Some(ArrivingAnswerEnd::NotTaken { bytes: 41 })
        ),
        "{too_large:?}"
    );
    assert_eq!(quiesce.counters().dropped_total, 1);
    assert_eq!(quiesce.counters().buffered_records, 1);

    quiesce.release(IngestorQuiesceCause::EntityHold);
    let replayed = host.replay_buffered().await;
    assert!(matches!(replayed, Ok(true)), "{replayed:?}");
    host.flush()
        .await
        .expect("the group holding the retained answer flushes");
    assert_eq!(fixture.delivered_user_ids(2).await, user_ids(1..=2));
    fixture.finish().await;
}

/// The body of an arriving answer whose parts the test hands over one at a time: it waits for the
/// next part until the test sends one, and ends once the test drops its sender.
struct HandedBody {
    parts: nervix_primitives::sync::mpsc::UnboundedReceiver<&'static [u8]>,
}

#[async_trait]
impl nervix_connector::IngestorPollBody for HandedBody {
    async fn next_bytes(&mut self) -> nervix_connector::IngestorResult<Option<bytes::Bytes>> {
        let part = self.parts.recv().await;
        Ok(part.map(bytes::Bytes::from_static))
    }
}

/// One poll whose answer arrives in the parts the test sends on `parts`.
pub(super) fn handed_poll(
    parts: nervix_primitives::sync::mpsc::UnboundedReceiver<&'static [u8]>,
) -> IngestorPoll {
    IngestorPoll {
        answer: IngestorPollAnswer::Arriving(nervix_connector::ArrivingPollMessage {
            headers: RetainedIngestHeaders::none(),
            metadata: nervix_connector::ArrivingIngestMetadata::from_values(Vec::new()),
            body: Box::new(HandedBody { parts }),
        }),
        undecodable: Vec::new(),
        dropped_header_values: 0,
        observed_at: observed_at(),
    }
}

/// While an answer read as it arrives waits for the rest of a value, the bytes of that value count
/// in the node's line for ingest as payload held before decoding, and once the answer is decoded
/// and its rows delivered, the line gives everything back.
#[nervix_primitives::test]
async fn an_arriving_answer_counts_the_bytes_it_holds_unread() {
    let mut fixture = UnfoldingDomain::start().await;
    let memory = fixture.runtime.executor().held_memory().clone();
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture
        .host(quiesce, shutdown, arriving_intake("1KiB"))
        .await;
    let (parts, handed) = nervix_primitives::sync::mpsc::unbounded_channel::<&'static [u8]>();
    parts
        .send(b"{\"user_id\"")
        .assured("the answer's body keeps its receiver");

    let polled = nervix_primitives::task::spawn(async move {
        let intake = host
            .intake_poll(handed_poll(handed), NonZeroUsize::MIN)
            .await;
        (host, intake)
    });
    eventually(
        "the 10 bytes of the value that has not ended count while the answer waits",
        || ingest_bytes(&memory) == 10,
    )
    .await;

    parts
        .send(b":1}\n{\"user_id\":2}")
        .assured("the answer's body keeps its receiver");
    drop(parts);
    let (mut host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), polled)
        .await
        .expect("the answer ends once its sender does")
        .expect("the polling task does not panic");
    let intake = intake.expect("the answer is taken in");
    assert!(intake.entered);
    assert!(
        matches!(intake.arriving, Some(ArrivingAnswerEnd::Read { bytes: 27 })),
        "{intake:?}"
    );
    host.flush()
        .await
        .expect("the group holding the answer's values flushes");
    assert_eq!(fixture.delivered_user_ids(2).await, user_ids(1..=2));
    eventually(
        "the line gives back the answer's bytes and rows once they are delivered",
        || ingest_bytes(&memory) == 0,
    )
    .await;
    fixture.finish().await;
}

/// An answer read whole for a pause that retains payloads counts its bytes as they arrive, and
/// once the pause buffer holds the answer they count there, once; replayed and delivered, they
/// leave the line.
#[nervix_primitives::test]
async fn an_answer_read_whole_for_a_pause_counts_once_its_buffer_holds_it() {
    let mut fixture = UnfoldingDomain::start().await;
    let memory = fixture.runtime.executor().held_memory().clone();
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = held_quiesce_control(
        &fixture,
        IngestQuiesceMode::Buffer {
            max_size: "64B".to_string(),
            overflow: IngestQuiesceOverflow::DropNewest,
        },
    );
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, arriving_intake("1KiB"))
        .await;
    let (parts, handed) = nervix_primitives::sync::mpsc::unbounded_channel::<&'static [u8]>();
    parts
        .send(b"{\"user_id\":1}\n")
        .assured("the answer's body keeps its receiver");

    let polled = nervix_primitives::task::spawn(async move {
        let intake = host
            .intake_poll(handed_poll(handed), NonZeroUsize::MIN)
            .await;
        (host, intake)
    });
    eventually(
        "the answer's first 14 bytes count while it is read whole",
        || ingest_bytes(&memory) == 14,
    )
    .await;

    parts
        .send(b"{\"user_id\":2}")
        .assured("the answer's body keeps its receiver");
    drop(parts);
    let (mut host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), polled)
        .await
        .expect("the answer ends once its sender does")
        .expect("the polling task does not panic");
    let intake = intake.expect("the answer is taken in");
    assert!(!intake.entered);
    assert!(
        matches!(intake.arriving, Some(ArrivingAnswerEnd::Read { bytes: 27 })),
        "{intake:?}"
    );
    assert_eq!(
        ingest_bytes(&memory),
        27,
        "the pause buffer holds the answer's 27 bytes, and they count once"
    );

    quiesce.release(IngestorQuiesceCause::EntityHold);
    let replayed = host.replay_buffered().await;
    assert!(matches!(replayed, Ok(true)), "{replayed:?}");
    host.flush()
        .await
        .expect("the group holding the retained answer flushes");
    assert_eq!(fixture.delivered_user_ids(2).await, user_ids(1..=2));
    eventually(
        "the line gives back the retained answer once its rows are delivered",
        || ingest_bytes(&memory) == 0,
    )
    .await;
    fixture.finish().await;
}

/// A poll's messages read whole that a pause retains count once in the node's line for ingest:
/// each intake batch hands the pause buffer the count it took off the poll's hold, and once the
/// pause ends and the batches are replayed and their rows delivered, they leave the line.
#[nervix_primitives::test]
async fn a_polls_batches_a_pause_retains_count_once_in_the_ingest_line() {
    let mut fixture = UnfoldingDomain::start().await;
    let memory = fixture.runtime.executor().held_memory().clone();
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = held_quiesce_control(
        &fixture,
        IngestQuiesceMode::Buffer {
            max_size: "64B".to_string(),
            overflow: IngestQuiesceOverflow::DropNewest,
        },
    );
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let mut host = fixture.host(quiesce.clone(), shutdown, PACED_INTAKE).await;

    let intake = host.intake_poll(poll_of_users(2), NonZeroUsize::MIN).await;
    assert!(
        matches!(
            intake,
            Ok(PollIntake {
                entered: false,
                arriving: None
            })
        ),
        "the pause retains both of the poll's batches: {intake:?}"
    );
    assert_eq!(
        ingest_bytes(&memory),
        26,
        "the pause buffer holds both batches' 13 bytes, and they count once"
    );

    quiesce.release(IngestorQuiesceCause::EntityHold);
    for batch in 1..=2 {
        let replayed = host.replay_buffered().await;
        assert!(
            matches!(replayed, Ok(true)),
            "the retained batch {batch} is replayed: {replayed:?}"
        );
        host.flush()
            .await
            .expect("the group holding the replayed batch flushes");
    }
    assert_eq!(fixture.delivered_user_ids(2).await, user_ids(1..=2));
    eventually(
        "the line gives back the retained batches once their rows are delivered",
        || ingest_bytes(&memory) == 0,
    )
    .await;
    fixture.finish().await;
}
