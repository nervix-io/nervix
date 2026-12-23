//! Where one session request stands between its arrival and its admission.
//!
//! Layer: edges.
//!
//! - **Owns.** The single decision between admitting a request and cancelling it, whether a
//!   cancellation still ends an admitted request, and the wake-up a cancellation delivers.
//! - **Depends on.** Tokio's notification primitive.
//! - **Must not know.** What a request does once admitted, or how its replies travel.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use nervix_primitives::sync::{
    Notify,
    atomic::{AtomicU8, Ordering},
};

/// The stage a request was cancelled at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum CancelledStage {
    /// The request had not been admitted, and never will be. It has no effects.
    BeforeAdmission,
    /// The request was admitted as one that a cancellation interrupts. It ends early by itself and
    /// answers what came of it.
    Interrupted,
    /// The request was already admitted. Its effects may still complete and are recovered by its
    /// identity; cancelling stops only the wait for them.
    AfterAdmission,
}

/// A request was cancelled before it was admitted, so it must not begin any effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) struct CancelledBeforeAdmission;

/// The admission decision of one request.
///
/// The request calls [`RequestAdmission::admit`] immediately before its first effect, and a
/// cancellation calls [`RequestAdmission::cancel`]. Whichever arrives first decides the stage for
/// good, so a request is never admitted after a cancellation reported it unadmitted.
///
/// Most requests run to their end once admitted, because their effects are recovered by their
/// identity. One that keeps nothing to recover calls [`RequestAdmission::admit_interruptible`]
/// instead: a later cancellation then ends its wait, and the request still answers for itself.
///
/// The decision is packed into one atomic byte, which this type alone reads and writes. From
/// `PENDING` it becomes `ADMITTED`, `CANCELLED` or `INTERRUPTIBLE`, and only the last one changes
/// once more, to `INTERRUPTED`.
#[derive(Debug, Default)]
pub(in crate::application) struct RequestAdmission {
    state: AtomicU8,
    cancelled: Notify,
}

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the derived default starts the packed admission byte at zero, which reads as \
                  pending"
    )
)]
const PENDING: u8 = 0;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed admission byte records admission as a value distinct from pending \
                  and cancelled"
    )
)]
const ADMITTED: u8 = 1;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed admission byte records cancellation as a value distinct from pending \
                  and admitted"
    )
)]
const CANCELLED: u8 = 2;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed admission byte records an admission that a cancellation can still \
                  interrupt as a value distinct from one that runs to its end"
    )
)]
const INTERRUPTIBLE: u8 = 3;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed admission byte records an interrupted request as a value distinct \
                  from one that was never admitted"
    )
)]
const INTERRUPTED: u8 = 4;

impl RequestAdmission {
    /// Admits the request unless a cancellation already decided otherwise.
    pub(in crate::application) fn admit(&self) -> Result<(), CancelledBeforeAdmission> {
        self.admit_as(ADMITTED)
    }

    /// Admits the request as one that a later cancellation interrupts, unless a cancellation already
    /// decided otherwise.
    pub(in crate::application) fn admit_interruptible(
        &self,
    ) -> Result<(), CancelledBeforeAdmission> {
        self.admit_as(INTERRUPTIBLE)
    }

    fn admit_as(&self, admitted: u8) -> Result<(), CancelledBeforeAdmission> {
        match self
            .state
            .compare_exchange(PENDING, admitted, Ordering::AcqRel, Ordering::Acquire)
        {
            Err(CANCELLED) => Err(CancelledBeforeAdmission),
            Ok(_) | Err(_) => Ok(()),
        }
    }

    /// Cancels the request, reporting where the cancellation found it.
    pub(in crate::application) fn cancel(&self) -> CancelledStage {
        let from_pending =
            self.state
                .compare_exchange(PENDING, CANCELLED, Ordering::AcqRel, Ordering::Acquire);
        let state = match from_pending {
            Ok(_) => {
                self.cancelled.notify_waiters();
                return CancelledStage::BeforeAdmission;
            }
            Err(state) => state,
        };
        match state {
            CANCELLED => CancelledStage::BeforeAdmission,
            INTERRUPTIBLE | INTERRUPTED => {
                // Only a cancellation changes an interruptible request, and storing the same value
                // again changes nothing.
                self.state.store(INTERRUPTED, Ordering::Release);
                self.cancelled.notify_waiters();
                CancelledStage::Interrupted
            }
            _ => CancelledStage::AfterAdmission,
        }
    }

    /// Whether a cancellation won the decision.
    pub(in crate::application) fn is_cancelled(&self) -> bool {
        self.state.load(Ordering::Acquire) == CANCELLED
    }

    /// Resolves once a cancellation wins the decision. It never resolves for an admitted request.
    pub(in crate::application) async fn cancelled_before_admission(&self) {
        self.became(CANCELLED).await;
    }

    /// Resolves once a cancellation interrupts the request, which was admitted as interruptible.
    pub(in crate::application) async fn interrupted(&self) {
        self.became(INTERRUPTED).await;
    }

    /// Waits for one of the two states a cancellation leaves, which are final.
    async fn became(&self, cancelled: u8) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let notified = self.cancelled.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.load(Ordering::Acquire) == cancelled {
                return;
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use meticulous::ResultExt as _;

    use super::*;

    #[test]
    fn the_first_of_admission_and_cancellation_decides_the_stage() {
        let admitted = RequestAdmission::default();
        assert_eq!(admitted.admit(), Ok(()));
        assert_eq!(admitted.cancel(), CancelledStage::AfterAdmission);
        assert_eq!(admitted.admit(), Ok(()));
        assert!(!admitted.is_cancelled());

        let cancelled = RequestAdmission::default();
        assert_eq!(cancelled.cancel(), CancelledStage::BeforeAdmission);
        assert_eq!(cancelled.admit(), Err(CancelledBeforeAdmission));
        assert_eq!(cancelled.cancel(), CancelledStage::BeforeAdmission);
        assert!(cancelled.is_cancelled());
        assert_eq!(
            cancelled.admit_interruptible(),
            Err(CancelledBeforeAdmission)
        );
    }

    #[test]
    fn a_cancellation_interrupts_a_request_that_was_admitted_as_interruptible() {
        let admission = RequestAdmission::default();
        assert_eq!(admission.admit_interruptible(), Ok(()));
        assert_eq!(admission.cancel(), CancelledStage::Interrupted);
        assert_eq!(admission.cancel(), CancelledStage::Interrupted);
        assert!(
            !admission.is_cancelled(),
            "the request was admitted, so it still answers for itself"
        );
    }

    #[nervix_primitives::test]
    async fn a_cancellation_before_admission_wakes_its_waiter() {
        let admission = nervix_primitives::sync::Arc::new(RequestAdmission::default());
        let waiter = admission.clone();
        let waiting =
            nervix_primitives::task::spawn(
                async move { waiter.cancelled_before_admission().await },
            );
        nervix_primitives::task::yield_now().await;
        assert_eq!(admission.cancel(), CancelledStage::BeforeAdmission);
        nervix_primitives::time::timeout(Duration::from_secs(5), waiting)
            .await
            .assured("a cancellation wakes the waiter within the deadline")
            .assured("the waiter does not panic");
    }

    #[nervix_primitives::test]
    async fn an_interruption_wakes_the_request_and_not_the_wait_for_its_admission() {
        let admission = nervix_primitives::sync::Arc::new(RequestAdmission::default());
        assert_eq!(admission.admit_interruptible(), Ok(()));
        let waiter = admission.clone();
        let interrupted = nervix_primitives::task::spawn(async move { waiter.interrupted().await });
        nervix_primitives::task::yield_now().await;
        assert!(!interrupted.is_finished());
        assert_eq!(admission.cancel(), CancelledStage::Interrupted);
        nervix_primitives::time::timeout(Duration::from_secs(5), interrupted)
            .await
            .assured("an interruption wakes the request within the deadline")
            .assured("the request does not panic");
        let unadmitted = admission.cancelled_before_admission();
        tokio::pin!(unadmitted);
        assert!(futures_util::poll!(unadmitted).is_pending());
    }
}
