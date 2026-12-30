//! Where one session request stands between its arrival and its admission.
//!
//! Layer: edges.
//!
//! - **Owns.** The single decision between admitting a request and cancelling it, the wake-up
//!   a cancellation that wins that decision delivers, and calling off a request that was admitted
//!   to answer its own cancellation.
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
    /// The request was already admitted. Its effects may still complete and are recovered by its
    /// identity; cancelling stops only the wait for them.
    AfterAdmission,
    /// The request was already admitted, and answers its own cancellation: it begins no further
    /// effect and replies with what it did.
    CalledOff,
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
/// A request whose effects come one after another, and whose reply says how far it came, calls
/// [`RequestAdmission::admit_answering`] instead. A cancellation that comes after it does not end
/// the wait for the request's reply: it resolves [`RequestAdmission::called_off`], and the request
/// ends itself.
///
/// The decision is packed into one atomic byte, which this type alone reads and writes: `PENDING`
/// until either transition, then `ADMITTED` or `CANCELLED` forever, or `ANSWERING`, which only
/// `CALLED_OFF` follows.
#[derive(Debug, Default)]
pub(in crate::application) struct RequestAdmission {
    state: AtomicU8,
    cancelled: Notify,
    authentication: Option<nervix_consensus::UserAuthentication>,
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
        reason = "the packed admission byte records the admission of a request that answers its \
                  own cancellation as a value distinct from every other stage"
    )
)]
const ANSWERING: u8 = 3;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed admission byte records that a request which answers its own \
                  cancellation was called off as a value distinct from every other stage"
    )
)]
const CALLED_OFF: u8 = 4;

impl RequestAdmission {
    pub(super) fn for_authentication(
        authentication: Option<nervix_consensus::UserAuthentication>,
    ) -> Self {
        Self {
            authentication,
            ..Self::default()
        }
    }

    fn decide(
        &self,
        already_admitted: impl FnOnce(u8) -> bool,
        change: impl FnOnce() -> Result<(), CancelledBeforeAdmission>,
    ) -> Result<(), CancelledBeforeAdmission> {
        match &self.authentication {
            Some(authentication) => match authentication.while_current(change) {
                Some(decided) => decided,
                None if already_admitted(self.state.load(Ordering::Acquire)) => Ok(()),
                None => Err(CancelledBeforeAdmission),
            },
            None => change(),
        }
    }

    /// Admits the request unless a cancellation already decided otherwise.
    pub(in crate::application) fn admit(&self) -> Result<(), CancelledBeforeAdmission> {
        self.decide(
            |state| state == ADMITTED,
            || match self.state.compare_exchange(
                PENDING,
                ADMITTED,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => Ok(()),
                Err(ADMITTED) => Ok(()),
                Err(_) => Err(CancelledBeforeAdmission),
            },
        )
    }

    /// Admits the request as [`Self::admit`] does. A cancellation that comes later calls it off
    /// and leaves the reply to the request, which waits on [`Self::called_off`].
    pub(in crate::application) fn admit_answering(&self) -> Result<(), CancelledBeforeAdmission> {
        self.decide(
            |state| matches!(state, ANSWERING | CALLED_OFF),
            || match self.state.compare_exchange(
                PENDING,
                ANSWERING,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => Ok(()),
                Err(ANSWERING | CALLED_OFF) => Ok(()),
                Err(_) => Err(CancelledBeforeAdmission),
            },
        )
    }

    pub(super) fn admitted(&self) -> bool {
        matches!(
            self.state.load(Ordering::Acquire),
            ADMITTED | ANSWERING | CALLED_OFF
        )
    }

    /// Cancels the request, reporting where the cancellation found it.
    pub(in crate::application) fn cancel(&self) -> CancelledStage {
        match self
            .state
            .compare_exchange(PENDING, CANCELLED, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => {
                self.cancelled.notify_waiters();
                CancelledStage::BeforeAdmission
            }
            Err(CANCELLED) => CancelledStage::BeforeAdmission,
            Err(ANSWERING | CALLED_OFF) => {
                // Nothing but this follows `ANSWERING`, so whichever cancellation stores it, the
                // request is called off.
                self.state.store(CALLED_OFF, Ordering::Release);
                self.cancelled.notify_waiters();
                CancelledStage::CalledOff
            }
            Err(_) => CancelledStage::AfterAdmission,
        }
    }

    /// Whether a cancellation won the decision.
    pub(in crate::application) fn is_cancelled(&self) -> bool {
        self.state.load(Ordering::Acquire) == CANCELLED
    }

    /// Resolves once a cancellation wins the decision. It never resolves for an admitted request.
    pub(in crate::application) async fn cancelled_before_admission(&self) {
        self.reaches(CANCELLED).await;
    }

    /// Resolves once a cancellation called off a request that [`Self::admit_answering`] admitted.
    /// It never resolves for a request admitted otherwise.
    pub(in crate::application) async fn called_off(&self) {
        self.reaches(CALLED_OFF).await;
    }

    /// Resolves once the request reaches `state`, which a cancellation stores and nothing follows.
    async fn reaches(&self, state: u8) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let notified = self.cancelled.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.load(Ordering::Acquire) == state {
                return;
            }
            notified.await;
        }
    }
}

/// What tells a running statement that whoever sent it wants it to go no further.
#[derive(Clone, Copy)]
pub(in crate::application) enum CallingOff<'a> {
    /// Cancelling the statement's request, or the end of its session, calls the statement off.
    WithRequest(&'a RequestAdmission),
    /// Nothing does: the statement runs to its end.
    Never,
}

impl CallingOff<'_> {
    /// Resolves once the statement is called off.
    pub(in crate::application) async fn called_off(self) {
        match self {
            Self::WithRequest(admission) => admission.called_off().await,
            Self::Never => std::future::pending().await,
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "admission_shuttle_tests.rs"]
mod shuttle_tests;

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

        let unanswered = RequestAdmission::default();
        assert_eq!(unanswered.cancel(), CancelledStage::BeforeAdmission);
        assert_eq!(unanswered.admit_answering(), Err(CancelledBeforeAdmission));
    }

    #[nervix_primitives::test]
    async fn a_request_that_answers_its_cancellation_is_called_off_and_never_reported_cancelled() {
        let admission = nervix_primitives::sync::Arc::new(RequestAdmission::default());
        assert_eq!(admission.admit_answering(), Ok(()));
        let waiter = admission.clone();
        let waiting = nervix_primitives::task::spawn(async move { waiter.called_off().await });
        nervix_primitives::task::yield_now().await;

        assert_eq!(admission.cancel(), CancelledStage::CalledOff);
        nervix_primitives::time::timeout(Duration::from_secs(5), waiting)
            .await
            .assured("calling the request off wakes the waiter within the deadline")
            .assured("the waiter does not panic");

        assert_eq!(admission.cancel(), CancelledStage::CalledOff);
        assert_eq!(admission.admit_answering(), Ok(()));
        assert!(!admission.is_cancelled());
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
}
