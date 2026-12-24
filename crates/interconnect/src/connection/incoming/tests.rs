//! Owner checks of the queue between the transport and the application.
//!
//! Layer: test harness.
//!
//! - **Owns.** The order of envelopes and marks, the instant a mark is reached, and what either
//!   end's closing does to the other.
//! - **Depends on.** The production queue.
//! - **Must not know.** The transport that fills the queue, or what an application does with an
//!   envelope.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{net::Ipv4Addr, pin::pin};

use futures_util::FutureExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, RemoteAckOutcome,
    RemoteAckRegistration,
};
use nervix_primitives::sync::mpsc::error::TryRecvError;

use super::{IncomingEnvelopes, IncomingQueue};
use crate::{Envelope, ReceivedEnvelope, TransportError};

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test's node names are valid")
}

/// What a peer sends once it finished the row registered under `ack_id`.
fn acknowledgement(ack_id: u64) -> Envelope {
    let registration = RemoteAckRegistration {
        ack_id,
        registrar: ClusterNodeIdentity::new(node("node-a"), ClusterNodeIncarnation::new(1)),
    };
    Envelope::Ack(registration.resolution(RemoteAckOutcome::Ack))
}

fn received(ack_id: u64) -> ReceivedEnvelope {
    ReceivedEnvelope::new(
        (Ipv4Addr::LOCALHOST, 0).into(),
        node("node-b"),
        acknowledgement(ack_id),
        None,
    )
}

/// Queues the acknowledgements of `ack_ids` in a queue with a place for each.
async fn queue_of(ack_ids: &[u64], capacity: usize) -> (IncomingQueue, IncomingEnvelopes) {
    let (queue, envelopes) = IncomingQueue::with_capacity(capacity);
    for ack_id in ack_ids {
        queue
            .send(received(*ack_id))
            .await
            .assured("the application holds its end of the queue");
    }
    (queue, envelopes)
}

/// Takes the next envelope, which has to be the acknowledgement `ack_id`.
async fn take(envelopes: &mut IncomingEnvelopes, ack_id: u64) {
    let taken = envelopes
        .recv()
        .await
        .assured("the transport holds its end of the queue");
    assert_eq!(taken.envelope, acknowledgement(ack_id));
}

#[nervix_primitives::test]
async fn a_mark_is_reached_only_once_everything_queued_before_it_was_applied() {
    let (queue, mut envelopes) = queue_of(&[1, 2], 4).await;
    let mut waiting = pin!(queue.wait_until_applied());
    assert!(waiting.as_mut().now_or_never().is_none());

    take(&mut envelopes, 1).await;
    assert!(
        waiting.as_mut().now_or_never().is_none(),
        "an envelope queued before the mark was not taken yet"
    );
    take(&mut envelopes, 2).await;
    assert!(
        waiting.as_mut().now_or_never().is_none(),
        "the application applies an envelope after it took it, so taking the last one says \
         nothing about that one yet"
    );

    // The application applied both and asks for the next envelope, of which there is none.
    assert!(envelopes.recv().now_or_never().is_none());
    assert!(
        waiting.as_mut().now_or_never().is_some(),
        "the application applied everything queued before the mark"
    );
}

#[nervix_primitives::test]
async fn an_envelope_queued_behind_a_mark_neither_holds_the_wait_back_nor_is_lost() {
    let (queue, mut envelopes) = queue_of(&[1], 4).await;
    let mut waiting = pin!(queue.wait_until_applied());
    assert!(waiting.as_mut().now_or_never().is_none());
    queue
        .send(received(2))
        .await
        .assured("the application holds its end of the queue");

    take(&mut envelopes, 1).await;
    assert!(waiting.as_mut().now_or_never().is_none());
    take(&mut envelopes, 2).await;
    assert!(
        waiting.as_mut().now_or_never().is_some(),
        "the application passed the mark on its way to the envelope behind it"
    );
}

#[nervix_primitives::test]
async fn an_application_that_does_not_wait_reaches_the_marks_it_finds() {
    let (queue, mut envelopes) = queue_of(&[], 2).await;
    let mut waiting = pin!(queue.wait_until_applied());
    assert!(waiting.as_mut().now_or_never().is_none());

    assert!(
        matches!(envelopes.try_recv(), Err(TryRecvError::Empty)),
        "a mark is no envelope"
    );
    assert!(waiting.as_mut().now_or_never().is_some());
}

#[nervix_primitives::test]
async fn a_wait_ends_with_the_applications_end_wherever_its_mark_is() {
    let (queue, envelopes) = queue_of(&[1], 2).await;
    let mut queued = pin!(queue.wait_until_applied());
    assert!(queued.as_mut().now_or_never().is_none());
    // The queue is full now, so this mark has no place yet.
    let mut held_back = pin!(queue.wait_until_applied());
    assert!(held_back.as_mut().now_or_never().is_none());

    drop(envelopes);

    assert!(
        queued.as_mut().now_or_never().is_some(),
        "an application that is gone reaches no mark"
    );
    assert!(held_back.as_mut().now_or_never().is_some());
    assert!(
        queue.wait_until_applied().now_or_never().is_some(),
        "a wait that starts after the application ended has nothing to wait for"
    );
}

#[nervix_primitives::test]
async fn a_wait_ends_when_the_applications_end_goes_before_its_mark_takes_its_place() {
    let (queue, envelopes) = queue_of(&[], 1).await;
    let place = queue
        .entries
        .reserve()
        .await
        .assured("the empty queue has a place");

    drop(envelopes);

    // The queue takes the mark all the same and keeps it, because nobody drains it any more.
    assert!(
        queue.mark(place).now_or_never().is_some(),
        "nobody is left to reach the mark"
    );
}

#[nervix_primitives::test]
async fn a_closed_queue_refuses_envelopes_and_still_gives_what_it_holds() {
    let (queue, mut envelopes) = queue_of(&[1], 2).await;
    assert!(!queue.is_closed());

    envelopes.close();

    assert!(queue.is_closed());
    let refused = queue
        .send(received(2))
        .await
        .expect_err("a closed queue takes no envelope");
    assert!(matches!(
        refused.current_context(),
        TransportError::ShuttingDown
    ));
    take(&mut envelopes, 1).await;
    assert!(envelopes.recv().await.is_none());
}
