//! Tests of what allows the next try after each failure, and of the wait for it.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of how many tries the same inputs get, of which changes allow a fresh one,
//!   of what a finished rehearsal allows, and of when a rehearsal ends early.
//! - **Depends on.** The retry state under test, with a number in place of the cluster's inputs.
//! - **Must not know.** The inputs of a real cluster, or how a publication or a rehearsal runs.

use std::{collections::BTreeSet, convert::Infallible, time::Duration};

use nervix_models::IngestorName;
use nervix_primitives::{
    sync::{
        Arc, Notify,
        atomic::{AtomicBool, AtomicU32, Ordering},
        oneshot,
    },
    task::{spawn, yield_now},
    time::sleep,
};

use super::*;

type Retry = PublicationRetry<u32>;

/// The inputs of a try: the cluster's, as a number, and one of two topologies.
fn inputs(cluster: u32, topology: PartitionTopology) -> TryInputs<u32> {
    TryInputs { cluster, topology }
}

fn grown() -> PartitionTopology {
    PartitionTopology::default()
}

fn grown_again() -> PartitionTopology {
    let reader = IngestorName::parse("reader").expect("the test name is valid");
    PartitionTopology {
        suspended: BTreeSet::from([reader]),
        ..PartitionTopology::default()
    }
}

fn no_rehearsal(never: Infallible) -> JoinHandle<()> {
    match never {}
}

/// A rehearsal the test ends. Its owner sees when the task is gone.
struct Rehearsal {
    fits: oneshot::Sender<()>,
    gone: oneshot::Receiver<()>,
}

/// Fails the try `made` on `inputs` behind its gates, with a rehearsal the test ends.
fn fail_behind_gates(retry: &mut Retry, made: AllowedTry, inputs: TryInputs<u32>) -> Rehearsal {
    let (fits, fitted) = oneshot::channel::<()>();
    let (held, gone) = oneshot::channel::<()>();
    retry.record_failure(made, inputs, Failure::BehindGates(()), |()| {
        spawn(async move {
            let _held = held;
            if fitted.await.is_err() {
                pending::<()>().await;
            }
        })
    });
    Rehearsal { fits, gone }
}

/// Announcements that the test makes, each of which may or may not have changed an input.
struct Announced {
    announcements: watch::Receiver<()>,
}

impl InputChanges for Announced {
    fn mark_seen(&mut self) {
        self.announcements.mark_unchanged();
    }

    async fn changed(&mut self) {
        if self.announcements.changed().await.is_err() {
            pending::<()>().await;
        }
    }
}

fn announcements() -> (watch::Sender<()>, Announced) {
    let (sender, announcements) = watch::channel(());
    (sender, Announced { announcements })
}

/// The next event of a wait that no announcement and no input can end.
async fn until_rehearsed(retry: &mut Retry) {
    let (_sender, mut unchanged) = announcements();
    retry
        .next_try_allowed(&mut unchanged, || async { Some(1) })
        .await;
}

#[nervix_primitives::test]
async fn the_same_inputs_get_one_try_and_one_more_after_a_rehearsal() {
    let mut retry = Retry::new();
    let same = inputs(1, grown());
    assert_eq!(
        retry.allow_try(&same, Observation::Complete),
        Some(AllowedTry::First)
    );

    let rehearsal = fail_behind_gates(&mut retry, AllowedTry::First, same.clone());
    assert_eq!(
        retry.allow_try(&same, Observation::Complete),
        None,
        "nothing shows yet that another try would fit"
    );

    rehearsal
        .fits
        .send(())
        .expect("the rehearsal waits for the test");
    until_rehearsed(&mut retry).await;
    assert_eq!(
        retry.allow_try(&same, Observation::Complete),
        Some(AllowedTry::Rehearsed)
    );

    retry.record_failure(
        AllowedTry::Rehearsed,
        same.clone(),
        Failure::BehindGates(()),
        |()| panic!("a try that failed although it was rehearsed is not rehearsed again"),
    );
    for _ in 0..3 {
        assert_eq!(retry.allow_try(&same, Observation::Complete), None);
    }
}

/// Whatever is owed for a failed try, other inputs get a try of their own.
#[nervix_primitives::test]
async fn a_changed_input_allows_a_first_try_after_every_failure() {
    let failed = inputs(1, grown());
    let fail = |failure: Failure<Infallible>| {
        let mut retry = Retry::new();
        retry.record_failure(AllowedTry::First, failed.clone(), failure, no_rehearsal);
        retry
    };
    let rehearsing = || {
        let mut retry = Retry::new();
        let rehearsal = fail_behind_gates(&mut retry, AllowedTry::First, failed.clone());
        (retry, rehearsal)
    };

    for changed in [inputs(2, grown()), inputs(1, grown_again())] {
        for failure in [Failure::InputsChanged, Failure::RefusedByInputs] {
            assert_eq!(
                fail(failure).allow_try(&changed, Observation::Complete),
                Some(AllowedTry::First)
            );
        }
        let (mut retry, rehearsal) = rehearsing();
        assert_eq!(
            retry.allow_try(&changed, Observation::Complete),
            Some(AllowedTry::First)
        );
        rehearsal
            .gone
            .await
            .expect_err("a rehearsal of inputs that no longer hold ends unfinished");
        assert_eq!(
            retry.allow_try(&failed, Observation::Complete),
            Some(AllowedTry::First),
            "nothing is owed for the inputs before the change any more"
        );
    }
}

/// What the inputs of a try refuse, they refuse again.
#[nervix_primitives::test]
async fn a_try_refused_by_its_inputs_is_not_repeated_for_them() {
    let mut retry = Retry::new();
    let refused = inputs(1, grown());
    retry.record_failure(
        AllowedTry::First,
        refused.clone(),
        Failure::RefusedByInputs,
        no_rehearsal,
    );
    assert_eq!(retry.allow_try(&refused, Observation::Complete), None);
}

/// The inputs may read again as the failed try read them, such as a run that missed one probe. The
/// change under that try still means it says nothing about them.
#[nervix_primitives::test]
async fn a_try_whose_inputs_changed_under_it_is_repeated_at_the_announcement() {
    let mut retry = Retry::new();
    let same = inputs(1, grown());
    retry.record_failure(
        AllowedTry::First,
        same.clone(),
        Failure::InputsChanged,
        no_rehearsal,
    );
    let (sender, mut changes) = announcements();
    sender.send_replace(());

    let inputs_were_read = AtomicBool::new(false);
    retry
        .next_try_allowed(&mut changes, || async {
            inputs_were_read.store(true, Ordering::SeqCst);
            Some(1)
        })
        .await;

    assert!(
        !inputs_were_read.load(Ordering::SeqCst),
        "the announcement alone allows the try"
    );

    assert_eq!(
        retry.allow_try(&same, Observation::Complete),
        Some(AllowedTry::First)
    );
}

/// A topic that could not be observed counts as committed, so the topology of such a pass can
/// differ from the failed one without any topic having changed.
#[nervix_primitives::test]
async fn an_unobserved_topic_does_not_pass_for_a_changed_topology() {
    let mut retry = Retry::new();
    let rehearsal = fail_behind_gates(&mut retry, AllowedTry::First, inputs(1, grown()));

    let partial = inputs(1, grown_again());
    assert_eq!(retry.allow_try(&partial, Observation::Partial), None);
    rehearsal
        .fits
        .send(())
        .expect("the rehearsal goes on for the topology that failed");
    until_rehearsed(&mut retry).await;
    assert_eq!(retry.allow_try(&partial, Observation::Partial), None);
    assert_eq!(
        retry.allow_try(&inputs(1, grown()), Observation::Partial),
        Some(AllowedTry::Rehearsed),
        "the topology that was rehearsed is the one this pass decided"
    );
    assert_eq!(
        retry.allow_try(&inputs(2, grown_again()), Observation::Partial),
        Some(AllowedTry::First),
        "another cluster allows a try of what was observed"
    );
}

/// Another domain's schedule is announced by the same watch. It is read, found the same, and
/// waited past.
#[nervix_primitives::test]
async fn an_announcement_that_changes_no_input_ends_no_wait() {
    let mut retry = Retry::new();
    retry.record_failure(
        AllowedTry::First,
        inputs(1, grown()),
        Failure::RefusedByInputs,
        no_rehearsal,
    );
    let (sender, mut changes) = announcements();
    let cluster = Arc::new(AtomicU32::new(1));
    let read = Arc::new(Notify::new());
    let waiting = {
        let (cluster, read) = (cluster.clone(), read.clone());
        spawn(async move {
            retry
                .next_try_allowed(&mut changes, || async {
                    let inputs = cluster.load(Ordering::SeqCst);
                    read.notify_one();
                    Some(inputs)
                })
                .await;
        })
    };

    sender.send_replace(());
    read.notified().await;
    yield_now().await;
    assert!(!waiting.is_finished(), "the inputs read as they did before");

    cluster.store(2, Ordering::SeqCst);
    sender.send_replace(());
    waiting.await.expect("the changed input ends the wait");
}

/// A publication that ended well, or has nothing to publish any more, leaves nothing to wait for.
#[nervix_primitives::test]
async fn a_settled_publication_ends_its_rehearsal_and_waits_for_nothing() {
    let mut retry = Retry::new();
    let same = inputs(1, grown());
    let rehearsal = fail_behind_gates(&mut retry, AllowedTry::First, same.clone());

    retry.settle();

    rehearsal
        .gone
        .await
        .expect_err("the rehearsal has nothing left to find out");
    let (sender, mut changes) = announcements();
    sender.send_replace(());
    let waited = nervix_primitives::select! {
        biased;
        () = retry.next_try_allowed(&mut changes, || async { Some(2) }) => true,
        () = yield_now() => false,
    };
    assert!(!waited, "no try is owed");
    assert_eq!(
        retry.allow_try(&same, Observation::Complete),
        Some(AllowedTry::First)
    );
}

/// A watcher that ends takes its rehearsal with it, so no question of it outlives the watcher.
#[nervix_primitives::test]
async fn the_end_of_a_watcher_waits_until_its_rehearsal_stopped() {
    let mut retry = Retry::new();
    let mut rehearsal = fail_behind_gates(&mut retry, AllowedTry::First, inputs(1, grown()));
    yield_now().await;

    retry.end().await;

    assert_eq!(
        rehearsal.gone.try_recv(),
        Err(oneshot::error::TryRecvError::Closed),
        "the task is gone once the watcher ended"
    );
}

/// The cluster's inputs under which no try succeeds.
const FAILING: u32 = 1;
/// The cluster's inputs under which every try succeeds.
const PUBLISHABLE: u32 = 2;

/// A watcher that looks at its topics every second and always finds the same grown one.
struct SteadyWatch {
    cluster: Arc<AtomicU32>,
    /// How long a rehearsal takes until it fits.
    rehearsal: Duration,
    start: Instant,
    looks: usize,
    /// Each try, with the tenth of a second it was made in.
    tries: Vec<(AllowedTry, u128)>,
}

impl Watch for SteadyWatch {
    type Cluster = u32;

    async fn pass(&mut self, retry: &mut Retry) -> PassEnd {
        self.looks += 1;
        let read = inputs(self.cluster.load(Ordering::SeqCst), grown());
        let Some(allowed) = retry.allow_try(&read, Observation::Complete) else {
            return PassEnd::Watching;
        };
        self.tries
            .push((allowed, self.start.elapsed().as_millis() / 100));
        if read.cluster == PUBLISHABLE {
            retry.settle();
            return PassEnd::Outdated;
        }
        let rehearsal = Failure::BehindGates(self.rehearsal);
        retry.record_failure(allowed, read, rehearsal, |takes| spawn(sleep(takes)));
        PassEnd::Watching
    }

    async fn transaction_turn(&self) -> bool {
        true
    }

    async fn poll_due(&self) {
        sleep(Duration::from_secs(1)).await;
    }

    async fn cluster_inputs(&self) -> Option<u32> {
        Some(self.cluster.load(Ordering::SeqCst))
    }
}

/// The topics are looked at 3,600 times while the failure lasts, and the looks start no try. Both
/// later tries begin with their event, between two looks.
#[nervix_primitives::test(start_paused = true)]
async fn an_hour_of_looks_at_the_topics_adds_no_try() {
    let (sender, mut changes) = announcements();
    let cluster = Arc::new(AtomicU32::new(FAILING));
    let mut watch = SteadyWatch {
        cluster: cluster.clone(),
        rehearsal: Duration::from_millis(600_400),
        start: Instant::now(),
        looks: 0,
        tries: Vec::new(),
    };
    let recovering = spawn(async move {
        sleep(Duration::from_millis(3_600_900)).await;
        cluster.store(PUBLISHABLE, Ordering::SeqCst);
        sender.send_replace(());
    });

    follow(&mut watch, &mut Retry::new(), &mut changes).await;

    recovering.await.expect("the input changes once");
    assert_eq!(
        watch.tries,
        [
            (AllowedTry::First, 0),
            (AllowedTry::Rehearsed, 6_004),
            (AllowedTry::First, 36_009),
        ]
    );
    assert!(
        watch.looks > 3_600,
        "the watcher looked at its topics every second, {} times",
        watch.looks
    );
}
