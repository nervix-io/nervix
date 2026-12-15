//! The leader maintenance's committed inputs under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** That a change committed between a pass's read and its wait wakes the next pass,
//!   which reads it and re-arms its due instant, and that a burst of changes during one pass costs
//!   exactly one more pass.
//! - **Depends on.** The production pass inputs and Shuttle's scheduler.
//! - **Must not know.** Consensus storage, transactions or elapsed time.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use futures_util::FutureExt as _;
use meticulous::OptionExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::sync::{Arc, blocking::Mutex, watch};
use shuttle::future::block_on;

use super::PassInputs;

/// Stands in for committed state: the inactivity deadlines of open transactions.
type Deadlines = Arc<Mutex<BTreeSet<u64>>>;

#[test]
fn shuttle_a_transaction_committed_between_the_read_and_the_wait_re_arms_the_due_instant() {
    check_interleavings(|| {
        block_on(async {
            let (published, subscribed) = watch::channel(0_u64);
            let deadlines: Deadlines = Arc::new(Mutex::new(BTreeSet::from([30])));
            let mut inputs = PassInputs::new(vec![subscribed]);
            let committing = {
                let deadlines = Arc::clone(&deadlines);
                nervix_primitives::task::spawn(async move {
                    // A transaction opens with an earlier deadline, then its change is announced.
                    deadlines.lock().insert(10);
                    published.send_modify(|revision| {
                        *revision = revision
                            .checked_add(1)
                            .assured("the check commits one transaction");
                    });
                    published
                })
            };
            loop {
                inputs.mark_seen();
                let due = deadlines.lock().first().copied();
                if due == Some(10) {
                    break;
                }
                // The change landed after the read above: the wait ends and the next pass reads it.
                inputs.changed().await;
            }
            drop(committing.await.expect("the committing task ends"));
        });
    });
}

#[test]
fn shuttle_a_burst_of_commits_during_a_pass_costs_one_more_pass() {
    check_interleavings(|| {
        block_on(async {
            let (published, subscribed) = watch::channel(0_u64);
            let mut inputs = PassInputs::new(vec![subscribed]);
            inputs.mark_seen();
            // The pass runs while a burst of commits lands: it reads, in steps the burst can land
            // between, and ends only once the whole burst landed.
            let burst = nervix_primitives::task::spawn(async move {
                for _ in 0..3 {
                    published.send_modify(|revision| {
                        *revision = revision
                            .checked_add(1)
                            .assured("the burst commits three changes");
                    });
                    nervix_primitives::task::yield_now().await;
                }
                published
            });
            for _ in 0..3 {
                nervix_primitives::task::yield_now().await;
            }
            let published = burst.await.expect("the burst ends");
            // The burst left one pending change: the wait ends at once, for one more pass.
            inputs.changed().await;
            inputs.mark_seen();
            assert_eq!(
                *published.borrow(),
                3,
                "the one more pass reads every commit of the burst"
            );
            assert!(
                inputs.changed().now_or_never().is_none(),
                "after that one more pass, nothing is pending: the burst cost one pass"
            );
            drop(published);
        });
    });
}
