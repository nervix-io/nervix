//! Client producer link tests.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that the serving side of a link counts a forwarded batch as possibly
//!   admitted only once it cleared that batch, that losing the owning node answers every batch it
//!   never cleared as not admitted before it ends the producer, that a batch above the producer's
//!   grant is answered on the serving side and never handed to the link, and that the owning
//!   node's share of a credit shows in its held memory from its reservation until its batch's
//!   outcome.
//! - **Depends on.** The serving side's record of forwarded batches, a forwarded route's events,
//!   the owning node's share reservation and the task that carries its producer's events.
//! - **Must not know.** The interconnect transport, sessions, or the owning node's endpoint.

use std::num::NonZeroU64;

use bytes::Bytes;
use nervix_execution::HeldMemory;
use nervix_models::{
    ClientBatchDefect, ClientProducerAdmission, ClientProducerEndReason, ClientRowResult,
    ClientSubmissionOutcome, ClientSubmissionRefusal,
};
use nervix_primitives::sync::{mpsc, watch};

use super::*;

fn submission(id: u64) -> NonZeroU64 {
    NonZeroU64::new(id).assured("a literal non-zero identity")
}

/// A forwarded route whose owning node granted batches of at most `largest_batch` bytes, and the
/// events it answers its producer with.
fn route_granted(
    largest_batch: u64,
) -> (ForwardedRoute, mpsc::UnboundedReceiver<ClientProducerEvent>) {
    let (events, outcomes) = mpsc::unbounded_channel();
    let (admission, _admission) = watch::channel(ClientProducerAdmission::Open);
    let route = ForwardedRoute {
        events,
        admission,
        submissions: ForwardedSubmissions::default(),
        shares: ahash::HashMap::default(),
        largest_batch: NonZeroU64::new(largest_batch).assured("a literal non-zero grant"),
        max_rows: NonZeroU32::new(1024).assured("a literal non-zero row grant"),
        row_results: BTreeMap::new(),
    };
    (route, outcomes)
}

#[test]
fn a_batch_above_the_grant_is_answered_as_too_large_and_never_handed_to_the_link() {
    let (mut route, mut outcomes) = route_granted(1024);
    let largest = route.take(submission(1), Bytes::from(vec![0x5a; 1024]));
    assert_eq!(
        largest,
        Some(vec![0x5a; 1024]),
        "a batch as large as the grant goes over the link"
    );
    let above = route.take(submission(2), Bytes::from(vec![0x5a; 1025]));
    assert_eq!(
        above, None,
        "a batch one byte above the grant stays on this node"
    );
    assert_eq!(
        route.submissions.uncleared(),
        vec![submission(1)],
        "only the batch handed to the link waits for the owning node"
    );
    let Ok(ClientProducerEvent::Outcome {
        submission: answered,
        outcome,
        detail,
    }) = outcomes.try_recv()
    else {
        panic!("the batch above the grant is answered at once");
    };
    assert_eq!(answered.get(), submission(2));
    assert_eq!(
        outcome,
        ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::InvalidBatch(
            ClientBatchDefect::TooLarge
        )),
        "the serving node gives the answer the owning node gives a batch above its grant"
    );
    assert_eq!(
        detail.as_deref(),
        Some("a batch of 1025 bytes exceeds the 1024 byte limit")
    );
    assert!(
        outcomes.try_recv().is_err(),
        "the batch handed to the link is answered by the owning node alone"
    );
}

#[test]
fn only_a_batch_that_was_forwarded_and_has_no_outcome_is_cleared() {
    let mut submissions = ForwardedSubmissions::default();
    submissions.track(submission(1));
    submissions.track(submission(2));
    assert!(
        submissions.clear(submission(1)),
        "a forwarded batch is cleared"
    );
    submissions.answered(submission(2));
    assert!(
        !submissions.clear(submission(2)),
        "a batch that already has its outcome is no longer the owning node's to admit"
    );
    assert!(
        !submissions.clear(submission(3)),
        "a batch the serving node never forwarded is never cleared"
    );
    assert_eq!(
        submissions.uncleared(),
        Vec::<NonZeroU64>::new(),
        "the one batch left was cleared"
    );
}

#[test]
fn a_lost_owner_leaves_only_the_batches_it_never_cleared_not_admitted() {
    let (mut route, mut outcomes) = route_granted(1024);
    for id in 1..=4 {
        route.submissions.track(submission(id));
    }
    assert!(route.submissions.clear(submission(1)));
    assert!(route.submissions.clear(submission(3)));
    route.end_with_lost_owner();

    let mut refused = Vec::new();
    let mut ended = None;
    while let Ok(event) = outcomes.try_recv() {
        assert!(
            ended.is_none(),
            "an event followed the producer's end: {event:?}"
        );
        match event {
            ClientProducerEvent::Outcome {
                submission,
                outcome,
                detail,
            } => {
                assert_eq!(
                    outcome,
                    ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::ProducerEnded),
                    "a batch the owning node could not have admitted was not admitted"
                );
                assert!(detail.is_some(), "a refusal after a lost owner says why");
                refused.push(submission.get().get());
            }
            ClientProducerEvent::Ended(reason) => ended = Some(reason),
        }
    }
    assert_eq!(
        refused,
        vec![2, 4],
        "only the batches never cleared are refused, in submission order"
    );
    assert_eq!(
        ended,
        Some(ClientProducerEndReason::OwnerLost),
        "the producer ends as lost with its owner, after the refusals"
    );
}

#[test]
fn a_forwarded_reply_only_establishes_rows_after_its_last_part() {
    let ClientSubmissionOutcome::Rows(rows) = ClientSubmissionOutcome::from_row_results(
        [
            Some(ClientRowResult::Interrupted),
            None,
            Some(ClientRowResult::Interrupted),
        ]
        .into_iter(),
    ) else {
        panic!("the batch has two interrupted rows");
    };
    for lost in [false, true] {
        let (mut route, mut outcomes) = route_granted(1024);
        let id = submission(1);
        route.submissions.track(id);
        assert!(route.submissions.clear(id));
        let mut parts = ForwardedProducerRowsPart::split((*rows).clone(), 0);
        let first = parts
            .next()
            .assured("one entry fits in the root of the first result frame");
        assert!(route.receive_rows(id, first));
        assert!(
            outcomes.try_recv().is_err(),
            "a partial answer cannot establish the batch"
        );
        if lost {
            route.end_with_lost_owner();
            assert!(matches!(
                outcomes.try_recv(),
                Ok(ClientProducerEvent::Ended(
                    ClientProducerEndReason::OwnerLost
                ))
            ));
        } else {
            let last = parts
                .next()
                .assured("the other entry requires its own frame");
            assert!(route.receive_rows(id, last));
            let ClientProducerEvent::Outcome {
                submission,
                outcome,
                ..
            } = outcomes
                .try_recv()
                .assured("a complete answer is forwarded")
            else {
                panic!("the producer receives the submission outcome");
            };
            assert_eq!(submission.get(), id);
            assert_eq!(outcome, ClientSubmissionOutcome::Rows(rows.clone()));
        }
        assert!(outcomes.try_recv().is_err());
    }
}

#[test]
fn dense_forwarded_row_parts_fit_the_return_frames() {
    let ClientSubmissionOutcome::Rows(rows) = ClientSubmissionOutcome::from_row_results(
        std::iter::repeat_n(Some(ClientRowResult::Interrupted), 1024),
    ) else {
        panic!("the batch has interrupted rows");
    };
    for bytes in [ClientLinkBounds::smallest_bound().as_u64(), 1024] {
        let bound = NonZeroU64::new(bytes).assured("the frame bound holds an archive root");
        let parts = ForwardedProducerRowsPart::split(
            (*rows).clone(),
            ClientProducerLinkEvent::row_payload_bytes(bound),
        )
        .collect::<Vec<_>>();
        assert!(parts.len() > 1);
        for part in parts {
            let event = ClientProducerLinkEvent::Rows {
                key: u64::MAX,
                submission: NonZeroU64::MAX,
                part,
            };
            let archive = rkyv::to_bytes::<rkyv::rancor::Error>(&event)
                .assured("a result part is archivable");
            assert!(u64::try_from(archive.len()).assured("the archive length fits u64") <= bytes);
        }
    }
}

/// The bytes of the share the owning-node test reserves.
const SHARE_BYTES: u64 = 4_096;

/// The link-local key of the producer the owning-node test forwards.
const PRODUCER_KEY: u64 = 3;

/// What the node's `ingest` line holds now.
fn ingest(memory: &HeldMemory) -> u64 {
    memory
        .report()
        .bytes_of(HeldMemoryHolder::Ingest)
        .assured("a report lists every kind of holder")
}

/// The owning node's share of a forwarded producer's credit shows in that node's `ingest` line and
/// total from the moment it is held, while the batch that used it waits for its outcome, and leaves
/// both with that outcome.
#[nervix_primitives::test]
async fn an_owning_nodes_share_shows_in_its_ingest_line_until_its_batch_has_an_outcome() {
    let executor = Executor::default();
    let memory = executor.held_memory().clone();
    let (held, mut shares) = mpsc::unbounded_channel();
    let reserving = ReservingShare {
        executor: executor.clone(),
        ingest: memory.line(HeldMemoryHolder::Ingest),
        released: CancellationToken::new(),
        held,
    };
    let credit = submission(5);
    let bytes = NonZeroU64::new(SHARE_BYTES).assured("a literal non-zero size");
    reserving.hold(PRODUCER_KEY, credit, bytes).await;
    let HeldShare {
        key,
        credit: held_credit,
        reservation,
    } = shares
        .recv()
        .await
        .assured("the reservation returns its share to the link");
    assert_eq!((key, held_credit), (PRODUCER_KEY, credit));
    let charge = reservation.assured("an intake pool with room holds the share at once");
    assert_eq!(ingest(&memory), SHARE_BYTES);
    assert_eq!(memory.report().total_bytes, SHARE_BYTES);

    let (outcomes, events) = mpsc::unbounded_channel();
    let (_admission, admission) = watch::channel(ClientProducerAdmission::Open);
    let (_clearance_requests, clearances) = mpsc::unbounded_channel();
    let (charges, submitted) = mpsc::unbounded_channel();
    let (answers, mut link_answers) = mpsc::channel(4);
    let forwarding = nervix_primitives::task::spawn(forward_events(
        PRODUCER_KEY,
        ClientProducerEvents {
            outcomes: events,
            admission,
        },
        clearances,
        submitted,
        answers,
        1024,
    ));
    let batch = ClientSubmissionId::new(submission(7));
    charges
        .send(SubmittedShare {
            submission: batch,
            charge,
        })
        .assured("the events task keeps its share receiver until the producer ends");
    assert_eq!(
        ingest(&memory),
        SHARE_BYTES,
        "a forwarded batch keeps its share until its outcome"
    );
    outcomes
        .send(ClientProducerEvent::Outcome {
            submission: batch,
            outcome: ClientSubmissionOutcome::Completed,
            detail: None,
        })
        .assured("the events task keeps its outcome receiver until the producer ends");
    let answer = link_answers
        .recv()
        .await
        .assured("the events task carries the outcome to the serving node");
    let ClientProducerLinkEvent::Outcome {
        key,
        submission: answered_batch,
        outcome: ClientSubmissionOutcome::Completed,
        ..
    } = answer
    else {
        panic!("the batch's outcome goes back over the link, not {answer:?}");
    };
    assert_eq!((key, answered_batch), (PRODUCER_KEY, submission(7)));
    assert_eq!(
        ingest(&memory),
        0,
        "the batch's outcome gives the share back"
    );
    assert_eq!(memory.report().total_bytes, 0);
    assert_eq!(executor.memory(MemoryClass::Intake).reserved_bytes, 0);
    drop(outcomes);
    forwarding
        .await
        .assured("the events task ends once the producer's outcomes close");
}

/// A share larger than the owning node's whole intake pool is never held: the link hears that
/// nothing is held for the credit, and the node's held memory shows nothing of it.
#[nervix_primitives::test]
async fn a_share_the_owning_node_cannot_hold_shows_nothing() {
    let executor = Executor::default();
    let memory = executor.held_memory().clone();
    let capacity = executor.memory(MemoryClass::Intake).capacity_bytes;
    let (held, mut shares) = mpsc::unbounded_channel();
    let reserving = ReservingShare {
        executor: executor.clone(),
        ingest: memory.line(HeldMemoryHolder::Ingest),
        released: CancellationToken::new(),
        held,
    };
    let credit = submission(5);
    let above = capacity
        .checked_add(1)
        .assured("an intake pool is far smaller than u64::MAX");
    let bytes = NonZeroU64::new(above).assured("one byte above a pool's capacity is not zero");
    reserving.hold(PRODUCER_KEY, credit, bytes).await;
    let share = shares
        .recv()
        .await
        .assured("the reservation answers the link even when it holds nothing");
    assert_eq!((share.key, share.credit), (PRODUCER_KEY, credit));
    assert!(
        share.reservation.is_none(),
        "a share above the whole intake pool is refused at once"
    );
    assert_eq!(ingest(&memory), 0);
    assert_eq!(memory.report().total_bytes, 0);
}
