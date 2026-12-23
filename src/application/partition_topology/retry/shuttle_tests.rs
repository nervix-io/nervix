//! The watcher's loop, explored beside the events that allow its next try.
//!
//! Layer: test harness.
//! - **Owns.** That a changed input, or a rehearsal that fitted, allows the next try whatever step
//!   of the loop it arrives in, and that nothing else does.
//! - **Depends on.** The production loop and its retry state, and Shuttle's scheduler.
//! - **Must not know.** The topics, consensus, or how a publication runs.
//!
//! No poll of the modeled watcher ever comes due, so a lost event leaves the loop waiting for ever,
//! which Shuttle reports as a deadlock.

use std::future::pending;

use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
        oneshot, watch,
    },
    task::{spawn, yield_now},
};
use shuttle::future::block_on;

use super::*;

const JOINED: &str = "a modeled task's panic fails the Shuttle execution before its joiner resumes";

/// The cluster's inputs under which no try succeeds.
const FAILING: u32 = 1;
/// Other inputs under which no try succeeds.
const FAILING_TOO: u32 = 2;
/// The cluster's inputs under which every try succeeds.
const PUBLISHABLE: u32 = 3;

/// Explores `invariant` under random and PCT schedules. The loop selects among its events, which
/// takes random data from the scheduler, and a depth-first search refuses to supply any.
fn explore(invariant: impl Fn() + Clone + Send + Sync + 'static) {
    check_random(invariant.clone(), 1_000);
    check_pct(invariant, 1_000, 3);
}

/// A watcher whose topology was published nowhere yet.
struct ModeledWatch {
    cluster: Arc<AtomicU32>,
    /// What ends the rehearsal after each failure behind the gates, in their order.
    fitting: Vec<oneshot::Receiver<()>>,
    /// The inputs each try stood on.
    tries: Vec<(u32, AllowedTry)>,
    /// Told once a try that was rehearsed failed.
    failed_again: Option<oneshot::Sender<()>>,
}

impl Watch for ModeledWatch {
    type Cluster = u32;

    /// Ends the watcher with the try that publishes. A try takes a while, and what it read can
    /// change under it.
    async fn pass(&mut self, retry: &mut PublicationRetry<u32>) -> PassEnd {
        let read = self.cluster.load(Ordering::SeqCst);
        let inputs = TryInputs {
            cluster: read,
            topology: PartitionTopology::default(),
        };
        let Some(allowed) = retry.allow_try(&inputs, Observation::Complete) else {
            return PassEnd::Watching;
        };
        self.tries.push((read, allowed));
        yield_now().await;
        let failure = if self.cluster.load(Ordering::SeqCst) != read {
            Failure::InputsChanged
        } else if read == PUBLISHABLE {
            return PassEnd::Outdated;
        } else {
            Failure::BehindGates(())
        };
        if allowed == AllowedTry::Rehearsed
            && let Some(failed_again) = self.failed_again.take()
        {
            failed_again
                .send(())
                .expect("the check waits for the second failure");
        }
        let fitting = &mut self.fitting;
        retry.record_failure(allowed, inputs, failure, |()| {
            let fits = fitting.pop();
            spawn(async move {
                let fitted = match fits {
                    Some(fits) => fits.await.is_ok(),
                    None => false,
                };
                if !fitted {
                    pending::<()>().await;
                }
            })
        });
        PassEnd::Watching
    }

    async fn poll_due(&self) {
        pending().await
    }

    async fn cluster_inputs(&self) -> Option<u32> {
        Some(self.cluster.load(Ordering::SeqCst))
    }
}

struct Announced(watch::Receiver<()>);

impl InputChanges for Announced {
    fn mark_seen(&mut self) {
        self.0.mark_unchanged();
    }

    async fn changed(&mut self) {
        if self.0.changed().await.is_err() {
            pending::<()>().await;
        }
    }
}

/// The inputs change twice and a rehearsal fits, each at any moment: before the first pass reads,
/// under a try, or while the loop decides to wait. The loop always comes to the inputs that can be
/// published, and gives each of the others at most the two tries they are due.
#[test]
fn shuttle_a_changed_input_allows_the_next_try_whenever_it_arrives() {
    explore(|| {
        block_on(async {
            let (announce, announcements) = watch::channel(());
            let cluster = Arc::new(AtomicU32::new(FAILING));
            let (fits, fitting) = oneshot::channel();
            let mut watch = ModeledWatch {
                cluster: cluster.clone(),
                fitting: vec![fitting],
                tries: Vec::new(),
                failed_again: None,
            };
            let changing = spawn(async move {
                for changed in [FAILING_TOO, PUBLISHABLE] {
                    cluster.store(changed, Ordering::SeqCst);
                    announce.send_replace(());
                }
                announce
            });
            // The rehearsal may be over with the inputs it was made for, and nobody listens then.
            let rehearsing = spawn(async move { fits.send(()).is_ok() });

            follow(
                &mut watch,
                &mut PublicationRetry::new(),
                &mut Announced(announcements),
            )
            .await;

            changing.await.expect(JOINED);
            rehearsing.await.expect(JOINED);
            for failing in [FAILING, FAILING_TOO] {
                let made = watch.tries.iter().filter(|(read, _)| *read == failing);
                assert!(
                    made.count() <= 2,
                    "the same inputs got more than two tries: {:?}",
                    watch.tries
                );
            }
        });
    });
}

/// Two changes of another domain are announced and a rehearsal fits, each at any moment. The
/// rehearsal allows one more try and the announcements none. Only once that try failed as well do
/// the inputs change, right behind one more change of another domain, so the loop may still be
/// reading the inputs for that one. This allows the try that publishes.
#[test]
fn shuttle_a_fitting_rehearsal_allows_one_more_try_and_other_announcements_none() {
    explore(|| {
        block_on(async {
            let (announce, announcements) = watch::channel(());
            let cluster = Arc::new(AtomicU32::new(FAILING));
            let (fits, fitting) = oneshot::channel();
            let (failed_again, second_failure) = oneshot::channel();
            let mut watch = ModeledWatch {
                cluster: cluster.clone(),
                fitting: vec![fitting],
                tries: Vec::new(),
                failed_again: Some(failed_again),
            };
            let rehearsing = spawn(async move { fits.send(()).is_ok() });
            let announcing = spawn(async move {
                for _ in 0..2 {
                    announce.send_replace(());
                }
                second_failure.await.expect(JOINED);
                announce.send_replace(());
                cluster.store(PUBLISHABLE, Ordering::SeqCst);
                announce.send_replace(());
                announce
            });

            follow(
                &mut watch,
                &mut PublicationRetry::new(),
                &mut Announced(announcements),
            )
            .await;

            announcing.await.expect(JOINED);
            assert!(
                rehearsing.await.expect(JOINED),
                "the rehearsal ran to its end"
            );
            assert_eq!(
                watch.tries,
                [
                    (FAILING, AllowedTry::First),
                    (FAILING, AllowedTry::Rehearsed),
                    (PUBLISHABLE, AllowedTry::First),
                ]
            );
        });
    });
}
