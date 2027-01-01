//! Branches that record their input while their unit reads its lifecycle, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariant that a lifecycle read at a revision holds every input that revision
//!   counts.
//! - **Depends on.** The production records of a unit's branches and the model harness's Shuttle runner.
//! - **Must not know.** What a branch does with its input, or how a lifecycle is stored.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::task::{spawn, yield_now};

use super::*;

/// How many inputs each branch takes. The n-th comes at n nanoseconds.
const INPUTS: i64 = 2;

const JOINS: &str = "Shuttle fails an execution when a model task panics";

/// The tasks of two branches record their input while the unit reads the lifecycle: first its
/// revision, then the latest input of every branch. A replica that holds the lifecycle at a revision
/// takes no other at the same one, so whatever the revision counts has to be in it already.
#[test]
fn shuttle_a_lifecycle_read_at_a_revision_holds_every_input_the_revision_counts() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let revision = LifecycleRevision::begin();
            let begin = || BranchActivity::begin(None, Timestamp::from_unix_nanos(0), &revision);
            let branches = [begin(), begin()];
            let recording = branches.clone().map(|branch| {
                spawn(async move {
                    for input in 1..=INPUTS {
                        nervix_primitives::task::consume_budget().await;
                        branch.record(&None, Timestamp::from_unix_nanos(input));
                    }
                })
            });

            for _ in 0..3 {
                let counted = revision.current();
                let mut held = 0;
                for branch in &branches {
                    held += branch.latest().at.unix_nanos().cast_unsigned();
                }
                assert!(
                    held >= counted,
                    "the lifecycle at revision {counted} holds only {held} inputs"
                );
                yield_now().await;
            }

            for task in recording {
                task.await.assured(JOINS);
            }
            assert_eq!(revision.current(), 2 * INPUTS.cast_unsigned());
            for branch in &branches {
                assert_eq!(branch.latest().at, Timestamp::from_unix_nanos(INPUTS));
            }
        });
    });
}
