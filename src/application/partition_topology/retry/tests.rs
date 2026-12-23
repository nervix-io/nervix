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
        atomic::{AtomicU32, Ordering},
        oneshot, watch,
    },
    task::{spawn, yield_now},
    time::{Instant, sleep},
};

use super::*;

type Retry = PublicationRetry<u32>;

/// The cluster's inputs as a number, all of which decides.
impl DecidingInputs for u32 {
    fn decide_as(&self, other: &Self) -> bool {
        self == other
    }
}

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

/// The change was announced while the try ran, so the wait after it ends at once.
#[nervix_primitives::test]
async fn inputs_that_changed_under_a_try_allow_the_next_one_at_once() {
    let mut retry = Retry::new();
    let (sender, mut changes) = announcements();
    sender.send_replace(());
    retry.record_failure(
        AllowedTry::First,
        inputs(1, grown()),
        Failure::InputsChanged,
        no_rehearsal,
    );

    retry
        .next_try_allowed(&mut changes, || async { Some(2) })
        .await;

    assert_eq!(
        retry.allow_try(&inputs(2, grown()), Observation::Complete),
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

/// Another domain's schedule is announced by the same watch. It is read, found to decide the same,
/// and waited past.
#[nervix_primitives::test]
async fn an_announcement_that_changes_no_decision_ends_no_wait() {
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
    announce: watch::Sender<()>,
    /// How many of its tries a commit overtakes that decides nothing. Those behind them fail behind
    /// their gates.
    overtaken: usize,
    /// How long a rehearsal takes until it fits.
    rehearsal: Duration,
    start: Instant,
    looks: usize,
    /// Each try, with the tenth of a second it was made in.
    tries: Vec<(AllowedTry, u128)>,
}

impl SteadyWatch {
    fn new(announce: watch::Sender<()>, overtaken: usize) -> Self {
        Self {
            cluster: Arc::new(AtomicU32::new(FAILING)),
            announce,
            overtaken,
            rehearsal: Duration::from_millis(600_400),
            start: Instant::now(),
            looks: 0,
            tries: Vec::new(),
        }
    }

    /// Makes the topology publishable after `failing`, and says so.
    fn recover_after(&self, failing: Duration) -> JoinHandle<()> {
        let (cluster, announce) = (self.cluster.clone(), self.announce.clone());
        spawn(async move {
            sleep(failing).await;
            cluster.store(PUBLISHABLE, Ordering::SeqCst);
            announce.send_replace(());
        })
    }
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
        let failure = if self.overtaken > 0 {
            self.overtaken -= 1;
            self.announce.send_replace(());
            Failure::InputsChanged
        } else {
            Failure::BehindGates(self.rehearsal)
        };
        retry.record_failure(allowed, read, failure, |takes| spawn(sleep(takes)));
        PassEnd::Watching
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
    let mut watch = SteadyWatch::new(sender, 0);
    let recovering = watch.recover_after(Duration::from_millis(3_600_900));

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

/// A label edited under a try gets its commit refused, and is over by then. It says nothing about
/// what the try waited for, so nothing is rehearsed. The edit was announced, yet the next try waits
/// for the next look at the topics: were the announcement enough, a guest whose state a try's own
/// flush resets would get one try after another without a pause.
#[nervix_primitives::test(start_paused = true)]
async fn a_try_that_a_commit_got_ahead_of_is_made_again_at_the_next_look() {
    let (sender, mut changes) = announcements();
    let mut watch = SteadyWatch::new(sender, 2);
    let recovering = watch.recover_after(Duration::from_millis(5_500));

    follow(&mut watch, &mut Retry::new(), &mut changes).await;

    recovering.await.expect("the input changes once");
    assert_eq!(
        watch.tries,
        [
            (AllowedTry::First, 0),
            (AllowedTry::First, 10),
            (AllowedTry::First, 20),
            (AllowedTry::First, 55),
        ],
        "the third try failed behind its gates, so the looks after it add none"
    );
}

/// A watcher whose passes end as they are told.
struct ScriptedWatch {
    ends: std::vec::IntoIter<PassEnd>,
    start: Instant,
    /// The tenth of a second each pass was made in.
    passes: Vec<u128>,
}

impl Watch for ScriptedWatch {
    type Cluster = u32;

    async fn pass(&mut self, _retry: &mut Retry) -> PassEnd {
        self.passes.push(self.start.elapsed().as_millis() / 100);
        self.ends
            .next()
            .expect("the last pass finds the watcher outdated")
    }

    async fn poll_due(&self) {
        sleep(Duration::from_secs(1)).await;
    }

    async fn cluster_inputs(&self) -> Option<u32> {
        Some(FAILING)
    }
}

/// What the publication let go first may have changed the topology it is made from.
#[nervix_primitives::test(start_paused = true)]
async fn a_publication_that_let_another_go_first_is_planned_again_at_once() {
    let (_sender, mut changes) = announcements();
    let ends = vec![
        PassEnd::Again,
        PassEnd::Again,
        PassEnd::Watching,
        PassEnd::Outdated,
    ];
    let mut watch = ScriptedWatch {
        ends: ends.into_iter(),
        start: Instant::now(),
        passes: Vec::new(),
    };

    follow(&mut watch, &mut Retry::new(), &mut changes).await;

    assert_eq!(watch.passes, [0, 0, 0, 10]);
}
