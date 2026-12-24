//! The submissions one producer holds, from the moment it takes a batch until the application takes
//! the batch's outcome, and the credit each of them holds.
//!
//! - **Owns.** The granted batch and byte credit, submission identities, each submission's pending,
//!   resolved or released state with the credit a resolved one still holds, the outcome of one
//!   whose delivery stopped without any, and waking every caller that waits for an outcome.
//! - **Depends on.** Tokio's semaphores and notification, and the producer's outcome vocabulary.
//! - **Must not know.** Exchanges, frames, or how an outcome was decided.
//!
//! A submission's credit comes back exactly once: when the application takes its outcome, when it
//! releases a resolved submission, or when the outcome of a submission it released earlier arrives.

use std::{collections::BTreeMap, num::NonZeroU64};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_primitives::sync::{
    Notify, OwnedSemaphorePermit, Semaphore, StdArc, blocking::Mutex as SyncMutex,
};

use super::{
    PendingSubmission, ProducerError, ProducerOutcome, SubmissionId, SubmissionUncertainty,
};

/// The submissions of one producer and the credit it was granted.
pub(super) struct SubmissionSlots {
    /// The granted batches. A submission holds one permit until its outcome is taken. Tokio's owned
    /// permits take the standard `Arc`.
    batches: StdArc<Semaphore>,
    /// The granted bytes. A submission holds its size until its outcome is taken.
    bytes: StdArc<Semaphore>,
    submissions: SyncMutex<Submissions>,
    /// Woken whenever a submission resolves.
    resolved: Notify,
}

#[derive(Default)]
struct Submissions {
    next: u64,
    slots: BTreeMap<SubmissionId, Slot>,
}

enum Slot {
    /// The batch waits to be sent, or for its outcome.
    Pending,
    /// The outcome, holding the credit the batch took until the application takes it.
    Resolved {
        outcome: ProducerOutcome,
        _credit: Credit,
    },
    /// The application released the submission before it resolved; its outcome and credit are
    /// dropped when it arrives.
    Released,
}

/// The credit one submission holds.
pub(super) struct Credit {
    _batch: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

/// A held submission whose outcome is still to come, with the credit it holds until then.
///
/// The submission gets an outcome however its delivery ends. One that stops without any, as when
/// its own code panics, leaves the batch of unknown outcome: it may have been sent.
pub(super) struct Unresolved<'a> {
    slots: &'a SubmissionSlots,
    id: SubmissionId,
    /// Taken by the outcome.
    credit: Option<Credit>,
}

impl Unresolved<'_> {
    /// Records the submission's outcome.
    pub(super) fn resolve(mut self, outcome: ProducerOutcome) {
        if let Some(credit) = self.credit.take() {
            self.slots.resolve(self.id, outcome, credit);
        }
    }
}

impl Drop for Unresolved<'_> {
    fn drop(&mut self) {
        let Some(credit) = self.credit.take() else {
            return;
        };
        let outcome = ProducerOutcome::OutcomeUnknown {
            cause: SubmissionUncertainty::SessionLost,
            message: "the client stopped following the batch before its outcome arrived"
                .to_string(),
        };
        self.slots.resolve(self.id, outcome, credit);
    }
}

impl SubmissionSlots {
    /// Slots granted `batches` batches and `bytes` bytes at once.
    pub(super) fn new(batches: usize, bytes: usize) -> Self {
        Self {
            batches: StdArc::new(Semaphore::new(batches)),
            bytes: StdArc::new(Semaphore::new(bytes)),
            submissions: SyncMutex::new(Submissions::default()),
            resolved: Notify::new(),
        }
    }

    /// Waits for one batch and `bytes` bytes of credit, or `None` once the slots are closed.
    pub(super) async fn credit(&self, bytes: u32) -> Option<Credit> {
        let batch = self.batches.clone().acquire_owned().await.ok()?;
        let bytes = self.bytes.clone().acquire_many_owned(bytes).await.ok()?;
        Some(Credit {
            _batch: batch,
            _bytes: bytes,
        })
    }

    /// Holds a new submission, pending until it resolves.
    pub(super) fn hold(&self) -> SubmissionId {
        let mut submissions = self.submissions.lock();
        submissions.next = submissions
            .next
            .checked_add(1)
            .assured("a producer submits fewer than u64::MAX batches");
        let id = SubmissionId(
            NonZeroU64::new(submissions.next).verified("the counter was advanced above"),
        );
        submissions.slots.insert(id, Slot::Pending);
        id
    }

    /// The held submission `id`, for whoever delivers its batch under `credit`.
    pub(super) fn unresolved(&self, id: SubmissionId, credit: Credit) -> Unresolved<'_> {
        Unresolved {
            slots: self,
            id,
            credit: Some(credit),
        }
    }

    /// Records a submission's outcome with the credit it holds until the application takes it.
    fn resolve(&self, id: SubmissionId, outcome: ProducerOutcome, credit: Credit) {
        let mut submissions = self.submissions.lock();
        let Some(slot) = submissions.slots.get_mut(&id) else {
            return;
        };
        match slot {
            Slot::Pending => {
                *slot = Slot::Resolved {
                    outcome,
                    _credit: credit,
                };
            }
            // Dropping the outcome and its credit is what releasing it before it resolved meant.
            Slot::Released => {
                submissions.slots.remove(&id);
            }
            Slot::Resolved { .. } => {}
        }
        drop(submissions);
        self.resolved.notify_waiters();
    }

    /// Takes a resolved submission's outcome, which returns its credit.
    fn take_resolved(
        &self,
        id: SubmissionId,
    ) -> error_stack::Result<Option<ProducerOutcome>, ProducerError> {
        let mut submissions = self.submissions.lock();
        match submissions.slots.get(&id) {
            None | Some(Slot::Released) => Err(Report::new(ProducerError::UnknownSubmission(id))),
            Some(Slot::Pending) => Ok(None),
            Some(Slot::Resolved { .. }) => {
                let Some(Slot::Resolved { outcome, .. }) = submissions.slots.remove(&id) else {
                    return Err(Report::new(ProducerError::UnknownSubmission(id)));
                };
                Ok(Some(outcome))
            }
        }
    }

    /// Waits for a submission's outcome and takes it, which returns its credit. The wait registers
    /// for the next resolution before it looks, so an outcome that arrives in between wakes it.
    pub(super) async fn rejoin(
        &self,
        id: SubmissionId,
    ) -> error_stack::Result<ProducerOutcome, ProducerError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let resolved = self.resolved.notified();
            let mut resolved = std::pin::pin!(resolved);
            resolved.as_mut().enable();
            if let Some(outcome) = self.take_resolved(id)? {
                return Ok(outcome);
            }
            resolved.await;
        }
    }

    /// Every submission held, in submission order, with the outcome of each that has one.
    pub(super) fn pending(&self) -> Vec<PendingSubmission> {
        let submissions = self.submissions.lock();
        let mut pending = Vec::with_capacity(submissions.slots.len());
        for (id, slot) in &submissions.slots {
            let outcome = match slot {
                Slot::Pending => None,
                Slot::Resolved { outcome, .. } => Some(outcome.clone()),
                Slot::Released => continue,
            };
            pending.push(PendingSubmission { id: *id, outcome });
        }
        pending
    }

    /// Lets go of a submission. A resolved one returns its outcome and its credit now; an
    /// unresolved one returns its credit once its outcome arrives, and nobody observes that outcome.
    pub(super) fn release(
        &self,
        id: SubmissionId,
    ) -> error_stack::Result<Option<ProducerOutcome>, ProducerError> {
        let mut submissions = self.submissions.lock();
        match submissions.slots.get(&id) {
            None | Some(Slot::Released) => Err(Report::new(ProducerError::UnknownSubmission(id))),
            Some(Slot::Pending) => {
                submissions.slots.insert(id, Slot::Released);
                Ok(None)
            }
            Some(Slot::Resolved { .. }) => {
                let Some(Slot::Resolved { outcome, .. }) = submissions.slots.remove(&id) else {
                    return Err(Report::new(ProducerError::UnknownSubmission(id)));
                };
                Ok(Some(outcome))
            }
        }
    }

    /// Stops granting credit: every wait for it ends, and so does every later one.
    pub(super) fn close(&self) {
        self.batches.close();
        self.bytes.close();
    }

    /// The granted batches no submission holds right now.
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn available_batches(&self) -> usize {
        self.batches.available_permits()
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "slots_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use meticulous::ResultExt as _;
    use nervix_primitives::time::timeout;

    use super::*;

    /// Generous: a step that takes this long never happens.
    const DEADLINE: Duration = Duration::from_secs(30);

    #[nervix_primitives::test]
    async fn a_submission_whose_delivery_panicked_ends_of_unknown_outcome() {
        let slots = StdArc::new(SubmissionSlots::new(1, 8));
        let credit = slots
            .credit(8)
            .await
            .assured("open slots grant their one batch");
        let id = slots.hold();
        let delivering = slots.clone();
        // The task's handle is dropped, so nothing awaits its panic.
        drop(nervix_primitives::task::spawn(async move {
            let _submission = delivering.unresolved(id, credit);
            panic!("injected panic in a batch's delivery");
        }));

        let outcome = timeout(DEADLINE, slots.rejoin(id))
            .await
            .assured("the wait for the outcome ends with the delivery")
            .assured("the slots hold the submission");
        assert!(
            matches!(
                outcome,
                ProducerOutcome::OutcomeUnknown {
                    cause: SubmissionUncertainty::SessionLost,
                    ..
                }
            ),
            "the delivery may have sent the batch: {outcome:?}"
        );
        let again = timeout(DEADLINE, slots.credit(8))
            .await
            .assured("taking the outcome returned the credit");
        assert!(again.is_some(), "the slots stay open");
    }
}
