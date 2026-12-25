//! Restore staging announcements under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** That a maintenance round which subscribed before it took the recorded work never
//!   misses work announced between its take and its wait, and takes each released or purged chunk
//!   set once.
//! - **Depends on.** The production staging signals and the server's Shuttle runner.
//! - **Must not know.** Database keys, reclamation or the maintenance loop's other inputs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::sync::Arc;

use super::RestoreStagingSignals;

#[test]
fn shuttle_a_release_between_the_take_and_the_wait_ends_the_wait() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let signals = Arc::new(RestoreStagingSignals::default());
            let mut changes = signals.subscribe();
            let releasing = Arc::clone(&signals);
            let releaser = nervix_primitives::task::spawn(async move {
                releasing.copy_released(vec![1]);
                releasing.headers_purged(vec![vec![2], vec![3]]);
            });
            let mut taken = Vec::new();
            loop {
                let work = signals.take();
                taken.extend(work.released);
                if taken.len() == 3 {
                    break;
                }
                // A release or a purge after the take above changed the watch after it recorded
                // its chunk sets, so this wait ends and the next take finds them.
                changes
                    .changed()
                    .await
                    .expect("the signals outlive the maintenance round");
            }
            releaser.await.expect("the releaser ends");
            let distinct: BTreeSet<_> = taken.iter().cloned().collect();
            assert_eq!(
                distinct.len(),
                3,
                "each released or purged chunk set is taken exactly once"
            );
            assert!(
                signals.take().released.is_empty(),
                "nothing released or purged stays behind after all were taken"
            );
        });
    });
}

#[test]
fn shuttle_an_owed_sweep_is_taken_once_whichever_round_sees_it() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let signals = Arc::new(RestoreStagingSignals::default());
            let mut changes = signals.subscribe();
            let publishing = Arc::clone(&signals);
            let publisher = nervix_primitives::task::spawn(async move { publishing.sweep_owed() });
            let mut sweeps = 0_usize;
            loop {
                if signals.take().sweep {
                    sweeps = sweeps.checked_add(1).expect("one sweep at most");
                    break;
                }
                changes
                    .changed()
                    .await
                    .expect("the signals outlive the maintenance round");
            }
            publisher.await.expect("the publisher ends");
            assert_eq!(sweeps, 1, "the owed sweep is taken by exactly one round");
            assert!(!signals.take().sweep, "a taken sweep is no longer owed");
        });
    });
}
