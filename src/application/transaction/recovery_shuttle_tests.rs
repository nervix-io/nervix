//! Recovery admission of committing transactions under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** That a released recovery permit starts a recovery that waits for one, and that a
//!   recovery cancelled while it waits gives its place to the next instead of holding a permit.
//! - **Depends on.** The production recovery owner and the server's Shuttle runner.
//! - **Must not know.** Commit execution, consensus or the leader's maintenance loop.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU64;

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::sync::Arc;
use shuttle::future::block_on;

use super::TransactionRecovery;

#[test]
fn shuttle_a_released_permit_starts_a_waiting_recovery_past_a_cancelled_one() {
    check_interleavings(|| {
        block_on(async {
            let recovery = Arc::new(TransactionRecovery::new(NonZeroU64::MIN));
            let held = recovery.admit().await;
            let cancelled = {
                let recovery = Arc::clone(&recovery);
                nervix_primitives::task::spawn(async move {
                    drop(recovery.admit().await);
                })
            };
            let waiting = {
                let recovery = Arc::clone(&recovery);
                nervix_primitives::task::spawn(async move {
                    drop(recovery.admit().await);
                })
            };
            cancelled.abort();
            drop(held);
            waiting
                .await
                .expect("the waiting recovery is admitted once the permit is released");
            // The cancelled recovery either ran before it was cancelled or gave its place back;
            // either way it holds no permit now.
            match cancelled.await {
                Ok(()) | Err(nervix_primitives::task::Cancelled) => {}
            }
            assert_eq!(
                recovery.permits.available_permits(),
                1,
                "every permit is free once the recoveries ended"
            );
        });
    });
}
