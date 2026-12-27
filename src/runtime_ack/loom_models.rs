//! The memory-ordering claims of an acknowledgement on its way to its source, explored by Loom
//! over the production roots, their tracker and the work count a row's holder lets go of.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants that a reading of a tracker never counts a confirmation without the
//!   resolution before it, and that a reader which finds a row's holder at rest finds the row's
//!   answer on its way.
//! - **Depends on.** The confirmed roots and their tracker, the drain count that a holder's work
//!   is counted in, and the Loom runner of `nervix-model-harness`.
//! - **Must not know.** Who holds a row, who has to hear its outcome, or what a stop does with a
//!   reading.
//!
//! One thread finishes the row and the main thread reads, so the only synchronization between them
//! is the counts' own. The root hands its outcome to its completion through a real channel, which
//! Loom does not see and which therefore orders nothing in a model. `just test-loom` runs the
//! models, and `just test-loom-qualification` shows that weakening the release each model depends
//! on makes it fail.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU32;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::{
    InvariantId,
    loom::{explore, spawn},
};
use nervix_models::{ClientProcessingFailure, ClientRowResult, ClientSubmissionOutcome};
use nervix_primitives::sync::{Arc, atomic::Ordering};

use super::{AckConfirmationReading, AckRootTracker, AckSet, RootCounts};
use crate::runtime_drain_count::DrainCount;

const CONFIRMED_AFTER_RESOLVED: InvariantId =
    InvariantId::new("runtime.acknowledgement.confirmed-after-resolved");
const ANSWERED_BEFORE_LET_GO: InvariantId =
    InvariantId::new("runtime.acknowledgement.answered-before-let-go");
const CLIENT_ROWS_BEFORE_COMPLETION: InvariantId =
    InvariantId::new("runtime.acknowledgement.client-rows-before-completion");

/// The source confirms a root as soon as it resolved. The reading takes the confirmed total first,
/// so one that counts the confirmation has to count the resolution too: it refuses the pair itself
/// when it does not.
#[test]
fn loom_a_reading_never_counts_a_confirmation_without_its_resolution() {
    explore(CONFIRMED_AFTER_RESOLVED, || {
        let tracker = Arc::new(AckRootTracker::default());
        let (root, completion) = AckSet::confirmed_roots(RootCounts::Domain(tracker.clone()));
        let confirming = spawn(move || {
            root.ack_success();
            drop(completion);
        });
        let reading = tracker.confirmations();
        confirming
            .join()
            .assured("the source only resolves one root and confirms it");
        assert!(
            reading.confirming <= 1 && reading.resolved <= 1,
            "one root resolves once and is confirmed once"
        );
    });
}

/// The holder of a row answers for it and then lets go of the work the row was. A stop reads the
/// work first and the acknowledgements after it, so work it finds gone has left its answer.
#[test]
fn loom_a_reader_that_finds_a_rows_holder_at_rest_finds_the_answer_on_its_way() {
    explore(ANSWERED_BEFORE_LET_GO, || {
        let tracker = Arc::new(AckRootTracker::default());
        let (root, completion) = AckSet::confirmed_roots(RootCounts::Domain(tracker.clone()));
        let work = Arc::new(DrainCount::default());
        work.add(1);
        let held = work.clone();
        let finishing = spawn(move || {
            root.ack_success();
            held.subtract(1);
        });
        let left = work.load(Ordering::Acquire);
        let reading = tracker.confirmations();
        finishing
            .join()
            .assured("the holder only answers for one row and lets go of it");
        if left == 0 {
            assert_eq!(
                reading,
                AckConfirmationReading {
                    confirming: 1,
                    resolved: 1,
                },
                "a reader found a row's holder at rest and no answer on its way"
            );
        }
        // The source confirms the row only now, after both sides are done.
        drop(completion);
    });
}

#[test]
fn loom_a_completed_batch_has_already_published_its_rejected_row() {
    explore(CLIENT_ROWS_BEFORE_COMPLETION, || {
        let (root, _completion) = AckSet::tracked_root(Arc::new(AckRootTracker::default()));
        let rows =
            root.attach_client_batch(NonZeroU32::new(2).assured("the model tracks two rows"));
        let [first, second]: [AckSet; 2] = rows
            .row_sets()
            .try_into()
            .assured("the graph receives one share per row");
        root.ack_success();

        let rejecting = spawn(move || first.no_ack("the first row was rejected"));
        second.ack_success();
        // The pending count is the completion witness. The join must not publish the rejected
        // row to this reader before it observes the root.
        if root.parts().0[0].is_resolved() {
            assert_eq!(
                rows.completed(),
                ClientSubmissionOutcome::from_row_results(
                    [
                        Some(ClientRowResult::failed(ClientProcessingFailure::Rejected)),
                        None,
                    ]
                    .into_iter()
                ),
                "a completed batch lost its published row rejection",
            );
        }
        rejecting
            .join()
            .assured("the modeled row resolver finishes");
    });
}
