//! A caller waiting until received envelopes were applied, racing the application that applies
//! them, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants that such a wait ends only after everything queued before it was
//!   applied, and that it ends when the application's end goes, wherever the mark then is.
//! - **Depends on.** The production queue and the interconnect Shuttle runner.
//! - **Must not know.** The transport that fills the queue, or what an envelope carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, RemoteAckOutcome,
    RemoteAckRegistration,
};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task,
};

use super::{IncomingEnvelopes, IncomingQueue};
use crate::Envelope;

const TASK_JOINS: &str = "a check task that panics fails the execution before its join returns";

/// The envelopes peers send in a check.
const SENT: u64 = 3;
/// A queue shorter than what is sent, so a mark also waits for its place.
const PLACES: usize = 2;

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the check's node names are valid")
}

/// Sends `SENT` acknowledgements as a peer does, and counts each once the queue took it, which is
/// when the peer hears that it arrived.
async fn send(queue: IncomingQueue, arrived: Arc<AtomicU64>) {
    for ack_id in 0..SENT {
        let registration = RemoteAckRegistration {
            ack_id,
            registrar: ClusterNodeIdentity::new(node("node-a"), ClusterNodeIncarnation::new(1)),
        };
        let envelope = Envelope::Ack(registration.resolution(RemoteAckOutcome::Ack));
        if queue.receive(node("node-b"), envelope).await.is_err() {
            return;
        }
        arrived.fetch_add(1, Ordering::SeqCst);
    }
}

/// The application: it applies each envelope after it took it, and counts it once applied.
async fn apply(mut envelopes: IncomingEnvelopes, applied: Arc<AtomicU64>) {
    while envelopes.recv().await.is_some() {
        task::yield_now().await;
        applied.fetch_add(1, Ordering::SeqCst);
    }
}

/// Whatever a peer was told had arrived before the wait began was applied before the wait ended.
/// The wait may begin before, between or after the envelopes, and its mark may wait for a place in
/// a full queue. A mark the application reached too early would leave an envelope unapplied, and
/// one it never reached would leave the wait running, which Shuttle reports as a deadlock.
fn a_wait_ends_only_after_everything_that_had_arrived_was_applied() {
    shuttle::future::block_on(async {
        let (queue, envelopes) = IncomingQueue::detached(PLACES);
        let arrived = Arc::new(AtomicU64::new(0));
        let applied = Arc::new(AtomicU64::new(0));
        let sending = task::spawn(send(queue.clone(), arrived.clone()));
        let applying = task::spawn(apply(envelopes, applied.clone()));

        let arrived_before = arrived.load(Ordering::SeqCst);
        queue.wait_until_applied().await;
        assert!(
            applied.load(Ordering::SeqCst) >= arrived_before,
            "a wait ended before the application applied an envelope that had arrived"
        );

        sending.await.assured(TASK_JOINS);
        drop(queue);
        applying.await.assured(TASK_JOINS);
        assert_eq!(
            applied.load(Ordering::SeqCst),
            SENT,
            "a mark cost the application an envelope"
        );
    });
}

#[test]
fn shuttle_a_wait_ends_only_after_everything_that_had_arrived_was_applied() {
    check_random_and_pct(a_wait_ends_only_after_everything_that_had_arrived_was_applied);
}

/// The application's end goes while a caller waits: before the caller's mark has a place, once the
/// queue holds the mark, or after the application reached it. A wait that missed the end would run
/// forever, which Shuttle reports as a deadlock. The modelled channel refuses a mark that was given
/// its place before the end went, where the real one keeps it, so an owner test holds that case.
fn a_wait_ends_when_the_applications_end_goes() {
    shuttle::future::block_on(async {
        let (queue, mut envelopes) = IncomingQueue::detached(PLACES);
        let arrived = Arc::new(AtomicU64::new(0));
        let sending = task::spawn(send(queue.clone(), arrived));
        let ending = task::spawn(async move {
            // The application takes one envelope and then stops, whatever the queue still holds.
            let taken = envelopes.recv().await;
            drop(envelopes);
            drop(taken);
        });

        queue.wait_until_applied().await;

        ending.await.assured(TASK_JOINS);
        sending.await.assured(TASK_JOINS);
        assert!(queue.is_closed());
    });
}

#[test]
fn shuttle_a_wait_ends_when_the_applications_end_goes() {
    check_random_and_pct(a_wait_ends_when_the_applications_end_goes);
}
