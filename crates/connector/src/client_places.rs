//! Admission to the work a connector client can run beside its other work.
//!
//! Layer: connector contract.
//! - **Owns.** A client's places, their waits and the time spent waiting for one.
//! - **Depends on.** The asynchronous semaphore and the monotonic clock.
//! - **Must not know.** Connection testing, requests, retry policy or graph placement.

use std::{cell::Cell, future::Future, num::NonZeroU32, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{
        OwnedSemaphorePermit, Semaphore, StdArc, TryAcquireError,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};
use nervix_recovery::Discarded as _;

/// The maximum work one client can run on this node, admitted in arrival order.
#[derive(Debug)]
pub struct ClientPlaces {
    permits: StdArc<Semaphore>,
    maximum: usize,
    waiting: AtomicUsize,
}

/// A momentary view of the places in use and the requests waiting for one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClientPlacesUsed {
    pub running: usize,
    pub waiting: usize,
}

impl ClientPlaces {
    pub fn new(maximum: NonZeroU32) -> Self {
        let maximum = usize::try_from(maximum.get())
            .assured("native connector targets can represent a 32-bit count");
        Self {
            permits: StdArc::new(Semaphore::new(maximum)),
            maximum,
            waiting: AtomicUsize::new(0),
        }
    }

    pub fn maximum(&self) -> usize {
        self.maximum
    }

    /// Waits for a place before the caller starts opening a connection or sending a request.
    pub async fn acquire(&self) -> OwnedSemaphorePermit {
        let permits = StdArc::clone(&self.permits);
        match permits.try_acquire_owned() {
            Ok(place) => return place,
            Err(TryAcquireError::NoPermits | TryAcquireError::Closed) => {}
        }
        let _capacity_wait = ClientCapacityWait::begin();
        let _waiting = WaitingPlace::new(&self.waiting);
        StdArc::clone(&self.permits)
            .acquire_owned()
            .await
            .assured("the client never closes its semaphore")
    }

    pub fn used(&self) -> ClientPlacesUsed {
        let running = self
            .maximum
            .checked_sub(self.permits.available_permits())
            .assured("returned permits came from this client's fixed capacity");
        ClientPlacesUsed {
            running,
            waiting: self.waiting.load(Ordering::Relaxed),
        }
    }
}

struct WaitingPlace<'places>(&'places AtomicUsize);

impl<'places> WaitingPlace<'places> {
    fn new(waiting: &'places AtomicUsize) -> Self {
        waiting.fetch_add(1, Ordering::Relaxed);
        Self(waiting)
    }
}

impl Drop for WaitingPlace<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

nervix_primitives::unmodeled::task_local! {
    static CAPACITY_WAIT: Cell<Duration>;
}

/// Measures only the waits for client places within one attempt. Connection work after admission
/// and the external request itself contribute no time to this measurement.
pub async fn measure_client_capacity_wait<F: Future>(
    enabled: bool,
    attempt: F,
) -> (F::Output, Duration) {
    if !enabled {
        return (attempt.await, Duration::ZERO);
    }
    CAPACITY_WAIT
        .scope(Cell::new(Duration::ZERO), async {
            let result = attempt.await;
            let waited = CAPACITY_WAIT.with(Cell::get);
            (result, waited)
        })
        .await
}

/// A pending wait for a client place. Cancellation ends the wait too.
pub struct ClientCapacityWait(Instant);

impl ClientCapacityWait {
    pub fn begin() -> Self {
        Self(Instant::now())
    }
}

impl Drop for ClientCapacityWait {
    fn drop(&mut self) {
        CAPACITY_WAIT
            .try_with(|wait| {
                let elapsed = self.0.elapsed();
                let total = wait
                    .get()
                    .checked_add(elapsed)
                    .assured("the sequential waits fit within one attempt's lifetime");
                wait.set(total);
            })
            .discarded("a wait outside a measured attempt has no retry clock to update");
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the production admission owner")
)]
mod tests {
    use super::*;

    #[nervix_primitives::test(start_paused = true)]
    async fn a_capacity_wait_excludes_connection_and_request_work() {
        let client = ClientPlaces::new(NonZeroU32::MIN);
        let held = client.acquire().await;
        let queued_for = Duration::from_secs(4);
        let release = nervix_primitives::task::spawn(async move {
            nervix_primitives::time::sleep(queued_for).await;
            drop(held);
        });

        let ((), waited) = measure_client_capacity_wait(true, async {
            let _place = client.acquire().await;
            nervix_primitives::time::sleep(Duration::from_secs(2)).await;
        })
        .await;
        assert_eq!(waited, queued_for);
        release
            .await
            .assured("the first request releases its place");
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "models the production admission owner")
)]
mod shuttle_tests {
    use std::task::Context;

    use nervix_model_harness::shuttle::check_dfs;

    use super::*;

    fn pending<F: Future>(future: std::pin::Pin<&mut F>) -> bool {
        let mut context = Context::from_waker(std::task::Waker::noop());
        future.poll(&mut context).is_pending()
    }

    #[test]
    fn shuttle_client_places_grant_in_arrival_order() {
        check_dfs(
            || {
                shuttle::future::block_on(async {
                    let client = ClientPlaces::new(NonZeroU32::MIN);
                    let busy = client.acquire().await;
                    let mut first = Box::pin(client.acquire());
                    let mut next = Box::pin(client.acquire());
                    assert!(pending(first.as_mut()));
                    assert!(pending(next.as_mut()));
                    assert_eq!(
                        client.used(),
                        ClientPlacesUsed {
                            running: 1,
                            waiting: 2
                        }
                    );

                    let release = nervix_primitives::task::spawn(async move { drop(busy) });
                    let first = first.await;
                    assert!(pending(next.as_mut()));
                    drop(first);
                    drop(next.await);
                    release
                        .await
                        .assured("the previous request releases its place");
                    assert_eq!(
                        client.used(),
                        ClientPlacesUsed {
                            running: 0,
                            waiting: 0
                        }
                    );
                })
            },
            None,
        );
    }

    #[test]
    fn shuttle_a_canceled_client_wait_leaves_the_place_for_the_next_request() {
        check_dfs(
            || {
                shuttle::future::block_on(async {
                    let client = ClientPlaces::new(NonZeroU32::MIN);
                    let busy = client.acquire().await;
                    let mut canceled = Box::pin(client.acquire());
                    let mut next = Box::pin(client.acquire());
                    assert!(pending(canceled.as_mut()));
                    assert!(pending(next.as_mut()));

                    let release = nervix_primitives::task::spawn(async move { drop(busy) });
                    drop(canceled);
                    drop(next.await);
                    release
                        .await
                        .assured("the previous request releases its place");
                    assert_eq!(
                        client.used(),
                        ClientPlacesUsed {
                            running: 0,
                            waiting: 0
                        }
                    );
                })
            },
            None,
        );
    }
}
