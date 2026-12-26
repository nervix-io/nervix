//! The admission of a request beside its cancellation, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** That whoever cancels a request is told what becomes of it: a request reported as not
//!   admitted never is, and one that answers its own cancellation learns of it wherever it stands.
//! - **Depends on.** The production admission of a request and Shuttle's scheduler.
//! - **Must not know.** What a request does once admitted, or how its replies travel.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::{sync::Arc, task};
use shuttle::future::block_on;

use super::*;

/// A request that answers its own cancellation asks to be admitted while its client cancels it and
/// the session it came over ends.
///
/// Both are told the same, and it is what became of the request. A request that was admitted after
/// all would begin effects nobody expects any more. One that looked at its stage before it
/// registered for the wake could wait for good, which Shuttle reports as a deadlock.
#[test]
fn shuttle_a_request_is_called_off_exactly_when_it_was_admitted_before_its_cancellation() {
    check_interleavings(|| block_on(a_request_that_is_cancelled_twice()));
}

async fn a_request_that_is_cancelled_twice() {
    let admission = Arc::new(RequestAdmission::default());
    let mut cancellations = Vec::new();
    for _ in 0..2 {
        let admission = admission.clone();
        cancellations.push(task::spawn(async move { admission.cancel() }));
    }

    let admitted = admission.admit_answering();
    let expected = match admitted {
        Ok(()) => {
            admission.called_off().await;
            CancelledStage::CalledOff
        }
        Err(CancelledBeforeAdmission) => CancelledStage::BeforeAdmission,
    };

    for cancellation in cancellations {
        task::consume_budget().await;
        let told = cancellation
            .await
            .assured("a panicking check task fails its Shuttle execution");
        assert_eq!(told, expected);
    }
    assert_eq!(
        admission.admit_answering(),
        admitted,
        "the first decision stands for good"
    );
    assert_eq!(admission.is_cancelled(), admitted.is_err());
}
