//! A client's claim on a request in an endpoint pause buffer.
//!
//! Layer: data plane.
//! - **Owns.** Exactly one admission or abandonment, the waiting client's reply and its deadline,
//!   and the one decision whether a route's ingestors take a WebSocket frame or its connection
//!   calls it off.
//! - **Depends on.** The ingestor's pause buffer, response dispositions and execution primitives.
//! - **Must not know.** Socket framing, statement Models, schedule installation or transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the pending endpoint response")
)]

use std::{fmt, future::pending};

use meticulous::ResultExt as _;
use nervix_models::ClientProcessingFailure;
use nervix_primitives::{
    sync::{
        Arc, CancellationToken, Notify,
        atomic::{AtomicU8, Ordering},
        blocking::Mutex,
        oneshot,
    },
    time::{Instant, sleep_until},
};
use nervix_recovery::NoReceiver;

use super::{
    AckCompletion, AckOutcome, AckProgress, IngestorQuiesceControl,
    endpoint_acknowledgement::{
        EndpointAdmissionRefusal, EndpointInputRefusal, EndpointRequestOutcome,
    },
};
use crate::metrics::{EndpointPauseRefusal, IngestorEndpointMetrics};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct EndpointPauseId(pub(super) u64);

/// A single transition coordinates the request future and the buffer's replay task. The atomic
/// selects the outcome alone. The buffer and response channel own all associated data.
#[derive(Debug)]
struct EndpointPauseClaim {
    disposition: AtomicU8,
    abandoned: CancellationToken,
    metrics: Option<IngestorEndpointMetrics>,
    bytes: i64,
}

impl EndpointPauseClaim {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(fixed, reason = "zero encodes an unresolved atomic admission claim")
    )]
    const WAITING: u8 = 0;
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the resolved admission value tells a racing cancellation that replay won"
        )
    )]
    const ADMITTED: u8 = 1;
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the resolved cancellation value tells a racing replay to discard the body"
        )
    )]
    const ABANDONED: u8 = 2;

    fn new(metrics: Option<IngestorEndpointMetrics>, bytes: usize) -> Self {
        let bytes = i64::try_from(bytes).assured("a request occupies an addressable byte slice");
        if let Some(metrics) = &metrics {
            metrics.begin_pause_wait(bytes);
        }
        Self {
            disposition: AtomicU8::new(Self::WAITING),
            abandoned: CancellationToken::new(),
            metrics,
            bytes,
        }
    }

    fn admit(&self) -> bool {
        self.transition(Self::ADMITTED)
    }

    fn transition(&self, disposition: u8) -> bool {
        let changed = self
            .disposition
            .compare_exchange(
                Self::WAITING,
                disposition,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok();
        if changed && let Some(metrics) = &self.metrics {
            metrics.end_pause_wait(self.bytes);
        }
        changed
    }

    fn abandon(&self) -> bool {
        let changed = self.transition(Self::ABANDONED);
        if changed {
            self.abandoned.cancel();
        }
        changed
    }

    fn admitted(&self) -> bool {
        self.disposition.load(Ordering::Relaxed) == Self::ADMITTED
    }

    fn waiting(&self) -> bool {
        self.disposition.load(Ordering::Relaxed) == Self::WAITING
    }
}

/// Whether the ingestors of a route take one WebSocket frame, or its connection calls it off.
///
/// Every ingestor takes the frame on its own: one at once, another out of its pause buffer much
/// later. The first that takes it decides for all of them, so a frame one ingestor has is never
/// called off at the others, and a frame that was called off reaches none. The atomic selects the
/// outcome alone and publishes no other data.
#[derive(Debug)]
struct EndpointFrameDecision {
    outcome: AtomicU8,
}

impl EndpointFrameDecision {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "zero encodes a frame no ingestor took and no one called off"
        )
    )]
    const OPEN: u8 = 0;
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the decided value tells a connection that an ingestor has its frame"
        )
    )]
    const TAKEN: u8 = 1;
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the decided value tells a racing replay that the frame was called off"
        )
    )]
    const CALLED_OFF: u8 = 2;

    /// Decides that the ingestors take the frame, and returns whether they do: not once its
    /// connection called it off.
    fn take(&self) -> bool {
        match self.outcome.compare_exchange(
            Self::OPEN,
            Self::TAKEN,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => true,
            Err(decided) => decided == Self::TAKEN,
        }
    }

    /// Calls the frame off, and returns whether it is: not once an ingestor took it.
    fn call_off(&self) -> bool {
        self.outcome
            .compare_exchange(
                Self::OPEN,
                Self::CALLED_OFF,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
    }
}

impl Default for EndpointFrameDecision {
    fn default() -> Self {
        Self {
            outcome: AtomicU8::new(Self::OPEN),
        }
    }
}

/// One WebSocket frame whose connection reads ahead while an ingestor of its route keeps the frame
/// waiting.
#[derive(Default)]
pub(crate) struct EndpointFramePause {
    decision: Arc<EndpointFrameDecision>,
    claims: Mutex<Vec<Arc<EndpointPauseClaim>>>,
    changed: Notify,
}

impl EndpointFramePause {
    /// Records that an ingestor took the frame as it arrived, or keeps it without an answer its
    /// client waits for. The dispatch that records it runs in the connection's own task, which
    /// drops the dispatch once it called the frame off.
    pub(super) fn record_taken(&self) {
        let taken = self.decision.take();
        debug_assert!(
            taken,
            "a connection that called its frame off dispatches it no further"
        );
    }

    pub(super) fn observe(&self, wait: &EndpointPauseWait<'_>) {
        nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one frame registers at most one claim per route binding before notifying its reader",
            self.claims.lock(),
        )
        .push(wait.claim.clone());
        self.changed.notify_waiters();
    }

    pub(crate) async fn wait_until_buffered(&self) {
        loop {
            let changed = self.changed.notified();
            let mut changed = std::pin::pin!(changed);
            changed.as_mut().enable();
            let is_buffered = nervix_primitives::expect_lint!(
                nervix::sync_acquisition,
                "the reader checks one frame's route bindings and releases them before waiting",
                self.claims.lock(),
            )
            .iter()
            .any(|claim| claim.waiting());
            if is_buffered {
                return;
            }
            changed.await;
        }
    }

    /// Calls the frame off at every ingestor of its route, and returns whether it did. It does not
    /// once one of them took the frame: that ingestor delivers it, so its client has to learn the
    /// frame's outcome rather than send it again. The connection that called its frame off drops
    /// the dispatch, which takes the frame out of the pause buffers.
    pub(crate) fn call_off(&self) -> bool {
        self.decision.call_off()
    }
}

pub(super) enum EndpointPauseOutcome {
    Finished(EndpointRequestOutcome),
    /// The request's messages were dispatched, and its answer waits for their acknowledgement, also
    /// once the copy of the ingestor that dispatched them has stopped.
    Acknowledging {
        completion: AckCompletion,
        /// What an enforced stop of that copy cuts its work with, this wait included.
        cut: CancellationToken,
        /// The refusal of the rest of the request's input, such as a body its codec refused after
        /// the messages before the failure, which answers the request once those messages were
        /// acknowledged.
        refused: Option<EndpointInputRefusal>,
    },
}

pub(super) struct EndpointPauseReply {
    claim: Arc<EndpointPauseClaim>,
    /// What the ingestors of the route and the connection decided about the frame, for a frame
    /// whose connection reads ahead.
    frame: Option<Arc<EndpointFrameDecision>>,
    deadline: Option<Instant>,
    sender: oneshot::Sender<EndpointPauseOutcome>,
}

impl fmt::Debug for EndpointPauseReply {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EndpointPauseReply")
            .field("claim", &self.claim)
            .field("frame", &self.frame)
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl EndpointPauseReply {
    pub(super) fn channel<'a>(
        control: &'a IngestorQuiesceControl,
        id: EndpointPauseId,
        bytes: usize,
        deadline: Option<Instant>,
        frame: Option<&EndpointFramePause>,
    ) -> (Self, EndpointPauseWait<'a>) {
        let claim = Arc::new(EndpointPauseClaim::new(
            control.metric_labels.endpoint().cloned(),
            bytes,
        ));
        let (sender, receiver) = oneshot::channel();
        let reply = Self {
            claim: claim.clone(),
            frame: frame.map(|frame| frame.decision.clone()),
            deadline,
            sender,
        };
        let wait = EndpointPauseWait {
            control,
            id,
            claim,
            deadline,
            receiver,
        };
        (reply, wait)
    }

    pub(super) fn acknowledged(&self) -> bool {
        self.deadline.is_some()
    }

    pub(super) fn abandoned(&self) -> bool {
        self.claim.disposition.load(Ordering::Relaxed) == EndpointPauseClaim::ABANDONED
    }

    pub(super) async fn wait_for_abandonment(&self) {
        self.claim.abandoned.cancelled().await;
    }

    /// Transitions to graph admission before the graph can see a row. A deadline already reached
    /// refuses admission even when its receiver has not been polled yet, and so does a connection
    /// that called its frame off. A frame another ingestor of its route took cannot be called off,
    /// so this one is admitted too.
    pub(super) fn admit(&self) -> bool {
        if let Some(deadline) = self.deadline
            && Instant::now() >= deadline
        {
            self.claim.abandon();
            return false;
        }
        if let Some(frame) = &self.frame
            && !frame.take()
        {
            self.claim.abandon();
            return false;
        }
        self.claim.admit()
    }

    pub(super) fn answer(self, result: EndpointPauseOutcome) {
        self.sender.send(result).means_peer_left("endpoint request");
    }
}

pub(super) struct EndpointPauseWait<'a> {
    control: &'a IngestorQuiesceControl,
    id: EndpointPauseId,
    claim: Arc<EndpointPauseClaim>,
    deadline: Option<Instant>,
    receiver: oneshot::Receiver<EndpointPauseOutcome>,
}

impl EndpointPauseWait<'_> {
    pub(super) async fn finish(self, shutdown: &CancellationToken) -> EndpointRequestOutcome {
        let deadline = self.deadline;
        self.finish_until(shutdown, async {
            match deadline {
                Some(deadline) => {
                    nervix_primitives::declare_timer!(
                        deadline,
                        "Bounds the wait by the operation's deadline",
                        sleep_until(deadline)
                    )
                    .await
                }
                None => pending::<()>().await,
            }
        })
        .await
    }

    async fn finish_until(
        mut self,
        shutdown: &CancellationToken,
        expiration: impl Future<Output = ()>,
    ) -> EndpointRequestOutcome {
        let work = async {
            match (&mut self.receiver).await {
                Ok(EndpointPauseOutcome::Finished(result)) => Some(result),
                Ok(EndpointPauseOutcome::Acknowledging {
                    completion,
                    cut,
                    refused,
                }) => Some(nervix_primitives::select! {
                    biased;
                    outcome = await_acknowledgement(completion) => outcome.refused_after(refused),
                    () = cut.cancelled() => EndpointRequestOutcome::Interrupted,
                    () = self.control.wait_until_intake_stops() => EndpointRequestOutcome::Interrupted,
                }),
                Err(_) => None,
            }
        };
        let stop_while_waiting = async {
            self.control.wait_until_intake_stops().await;
            if !self.claim.abandon() && self.claim.admitted() {
                pending::<()>().await;
            }
        };
        let outcome = nervix_primitives::select! {
            biased;
            outcome = work => {
                if let Some(outcome) = outcome {
                    outcome
                } else {
                    self.interruption()
                }
            }
            () = shutdown.cancelled() => self.interruption(),
            () = stop_while_waiting => self.interruption(),
            () = expiration => {
                if self.claim.abandon() || !self.claim.admitted() {
                    EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::PauseExpired)
                } else {
                    EndpointRequestOutcome::ProcessingFailed(ClientProcessingFailure::AckTimedOut)
                }
            }
        };
        if let Some(metrics) = &self.claim.metrics {
            match outcome {
                EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::PauseExpired) => {
                    metrics.record_pause_refusal(EndpointPauseRefusal::Deadline);
                }
                EndpointRequestOutcome::NotAdmitted(
                    EndpointAdmissionRefusal::IntakeEnded | EndpointAdmissionRefusal::InputRetired,
                ) => {
                    metrics.record_pause_refusal(EndpointPauseRefusal::IntakeEnded);
                }
                _ => {}
            }
        }
        outcome
    }

    fn interruption(&self) -> EndpointRequestOutcome {
        if self.claim.abandon() || !self.claim.admitted() {
            EndpointRequestOutcome::NotAdmitted(self.control.undelivered_refusal())
        } else {
            EndpointRequestOutcome::Interrupted
        }
    }
}

impl Drop for EndpointPauseWait<'_> {
    fn drop(&mut self) {
        self.claim.abandon();
        if !self.claim.admitted() {
            self.control.remove_waiting_endpoint(self.id);
        }
    }
}

pub(super) async fn await_acknowledgement(mut completion: AckCompletion) -> EndpointRequestOutcome {
    loop {
        nervix_primitives::task::consume_budget().await;
        match completion.wait_for_progress().await {
            AckProgress::Alive => {}
            AckProgress::Complete(AckOutcome::Ack) => return EndpointRequestOutcome::Completed,
            AckProgress::Complete(AckOutcome::NoAck(_) | AckOutcome::Stopped) => {
                return EndpointRequestOutcome::ProcessingFailed(ClientProcessingFailure::Rejected);
            }
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "endpoint_pause_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_ack::AckSet;

    #[nervix_primitives::test]
    async fn await_acknowledgement_rejects_stopped_domain_outcome() {
        let (acks, completion) = AckSet::root();
        acks.stopped();
        assert_eq!(
            await_acknowledgement(completion).await,
            EndpointRequestOutcome::ProcessingFailed(ClientProcessingFailure::Rejected)
        );
    }
}
