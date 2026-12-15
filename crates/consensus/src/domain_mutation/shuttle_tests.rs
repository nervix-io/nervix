//! The committed lease wait under racing releases, unrelated revisions and cancellation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks the committed mutation turn")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        oneshot, watch,
    },
    task,
};

use super::wait_for_mutation_turn;

#[test]
fn shuttle_a_mutation_turn_waits_for_a_release_racing_its_read() {
    check_random_and_pct(|| {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the modeled runtime needs no external resources")
            .block_on(async {
                let (leases, lease_changes) = watch::channel(0);
                let (domains, domain_changes) = watch::channel(0);
                let available = Arc::new(AtomicBool::new(false));
                let reader = available.clone();
                let completed = Arc::new(AtomicBool::new(false));
                let observed_completion = completed.clone();
                let waiter = task::spawn(async move {
                    assert!(
                        wait_for_mutation_turn(lease_changes, domain_changes, || {
                            reader.load(Ordering::SeqCst)
                        })
                        .await
                    );
                    observed_completion.store(true, Ordering::SeqCst);
                });
                domains.send_replace(1);
                task::yield_now().await;
                assert!(
                    !completed.load(Ordering::SeqCst),
                    "an unrelated applied revision leaves the turn held"
                );
                available.store(true, Ordering::SeqCst);
                leases.send_replace(2);
                waiter.await.assured("a successful model joins its waiter");
                assert!(completed.load(Ordering::SeqCst));
            });
    });
}

#[test]
fn shuttle_cancelling_a_mutation_turn_wait_removes_its_receivers() {
    check_random_and_pct(|| {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the modeled runtime needs no external resources")
            .block_on(async {
                let (leases, lease_changes) = watch::channel(0);
                let (domains, domain_changes) = watch::channel(0);
                let (subscribed, observing) = oneshot::channel();
                let waiter = task::spawn(async move {
                    let mut waiting = std::pin::pin!(wait_for_mutation_turn(
                        lease_changes,
                        domain_changes,
                        || false
                    ));
                    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
                    subscribed
                        .send(())
                        .assured("the caller waits for registration");
                    waiting.await
                });
                observing
                    .await
                    .assured("the task registered before cancellation");
                assert_eq!(leases.receiver_count(), 1);
                assert_eq!(domains.receiver_count(), 1);
                waiter.abort();
                assert!(waiter.await.is_err());
                assert_eq!(leases.receiver_count(), 0);
                assert_eq!(domains.receiver_count(), 0);
            });
    });
}
