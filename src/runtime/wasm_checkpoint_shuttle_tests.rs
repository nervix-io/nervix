//! The inputs a WASM guest callback holds back until its guest is saved, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariants of the acknowledgements one callback holds while its guest
//!   saves: they race the deliveries of the same inputs, are reported alive meanwhile, and each
//!   resolves exactly once, successfully only after the save.
//! - **Depends on.** The production callback holds, acknowledgement sets and the model harness's
//!   Shuttle runner.
//! - **Must not know.** Guest execution, what a save holds, stable storage, or replicas.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

// Unmodeled atomics are not Shuttle scheduling points, so each record below changes in the same
// scheduling step as the operation it records.
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::{
    sync::StdArc,
    unmodeled::sync::atomic::{AtomicBool, Ordering},
};

use super::*;
use crate::runtime_ack::AckOutcome;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// How saving the guest after one callback ends in a held-acknowledgement model.
#[derive(Clone, Copy)]
enum SaveEnd {
    /// The guest's state is saved in memory, which releases the holds.
    Saved,
    /// The guest could not save, which withholds every input the callback held.
    Failed,
}

/// How the downstream delivery of the callback's output ends.
#[derive(Clone, Copy)]
enum DeliveryEnd {
    Succeeded,
    Failed,
}

/// One input a callback carried into an output row: the processor's own share, the downstream
/// delivery of the output, and the hold kept until the guest is saved. The delivery resolves
/// concurrently with the branch finishing the callback, reporting the held input alive while the
/// guest saves, and ending the save. The input resolves exactly once: successfully only when the
/// guest was saved and the delivery succeeded, and never before the save released its hold.
fn held_input_resolves_once_after_the_save(save: SaveEnd, delivery: DeliveryEnd) {
    shuttle::future::block_on(async {
        let (processing, completion) = AckSet::root();
        let mut holds = WasmCallbackHolds::default();
        holds.hold(&processing);
        let delivered = processing.attached();
        let released = StdArc::new(AtomicBool::new(false));

        let observed_release = released.clone();
        let observer = nervix_primitives::task::spawn(async move {
            let outcome = completion.wait().await;
            if outcome == AckOutcome::Ack {
                assert!(
                    observed_release.load(Ordering::SeqCst),
                    "an input was acknowledged before the save of the guest released its hold"
                );
            }
            outcome
        });
        let delivering = nervix_primitives::task::spawn(async move {
            match delivery {
                DeliveryEnd::Succeeded => delivered.ack_success(),
                DeliveryEnd::Failed => delivered.no_ack("delivery failed"),
            }
        });
        let branch = nervix_primitives::task::spawn(async move {
            processing.ack_success();
            // The save under way reports the held input alive, racing its delivery's end.
            SharedRemoteAckTiming::default()
                .keep_alive_while(&holds, nervix_primitives::task::yield_now())
                .await;
            match save {
                SaveEnd::Saved => {
                    released.store(true, Ordering::SeqCst);
                    holds.release();
                }
                SaveEnd::Failed => {
                    for held in holds.acks() {
                        held.no_ack("the guest could not save its state");
                    }
                }
            }
        });
        branch.await.assured(MODEL_TASK_JOINS);
        delivering.await.assured(MODEL_TASK_JOINS);
        let outcome = observer.await.assured(MODEL_TASK_JOINS);
        let succeeded = matches!((save, delivery), (SaveEnd::Saved, DeliveryEnd::Succeeded));
        assert_eq!(
            outcome == AckOutcome::Ack,
            succeeded,
            "the input resolved {outcome:?}, but it succeeds only when both the save and its \
             delivery do"
        );
    });
}

fn a_held_input_resolves_once_after_its_guest_is_saved() {
    held_input_resolves_once_after_the_save(SaveEnd::Saved, DeliveryEnd::Succeeded);
}

fn a_held_input_whose_guest_cannot_save_is_negatively_acknowledged() {
    held_input_resolves_once_after_the_save(SaveEnd::Failed, DeliveryEnd::Succeeded);
}

fn a_held_input_whose_delivery_failed_is_negatively_acknowledged() {
    held_input_resolves_once_after_the_save(SaveEnd::Saved, DeliveryEnd::Failed);
}

fn a_held_input_whose_save_and_delivery_failed_resolves_once() {
    held_input_resolves_once_after_the_save(SaveEnd::Failed, DeliveryEnd::Failed);
}

#[test]
fn shuttle_a_held_input_resolves_once_after_its_guest_is_saved() {
    check_interleavings(a_held_input_resolves_once_after_its_guest_is_saved);
}

#[test]
fn shuttle_a_held_input_whose_guest_cannot_save_is_negatively_acknowledged() {
    check_interleavings(a_held_input_whose_guest_cannot_save_is_negatively_acknowledged);
}

#[test]
fn shuttle_a_held_input_whose_delivery_failed_is_negatively_acknowledged() {
    check_interleavings(a_held_input_whose_delivery_failed_is_negatively_acknowledged);
}

#[test]
fn shuttle_a_held_input_whose_save_and_delivery_failed_resolves_once() {
    check_interleavings(a_held_input_whose_save_and_delivery_failed_resolves_once);
}
