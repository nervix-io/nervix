//! A correlator branch's publications racing the tasks that save them, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** What a saved copy may hold while records arrive and pair: both sides as one event
//!   left them, never one side from before an event beside the other from behind it. And what the
//!   last saved copy holds once the branch ended in order: no record, however late a task saves
//!   a copy it took while the branch was running.
//! - **Depends on.** The production waiting state with its publisher and publications, and the
//!   Shuttle runner of the model harness.
//! - **Must not know.** A copy's bytes, the state store's files, or what a restored record does.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::VecDeque, pin::pin};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{CorrelatorMatchPolicy, Timestamp};
use nervix_primitives::sync::{blocking::Mutex, mpsc, watch};
use nervix_recovery::Discarded as _;

use super::{cases::Correlator, *};
use crate::{
    runtime::{ReorderKeyPart, processor_branch_task::ProcessorSnapshotRequest},
    runtime_ack::AckRootTracker,
    runtime_schema::RuntimeRow,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";
/// Copies the node saves to answer its replicas while its snapshot task saves its own.
const REPLICA_ANSWERS: usize = 2;
/// The schedules each of the two searches explores.
const SCHEDULES: usize = 1_000;
/// One more than the preemptions a priority schedule places.
const PCT_DEPTH: usize = 3;

/// The orders whose records wait on each side.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Waits {
    left: Vec<String>,
    right: Vec<String>,
}

impl Waits {
    fn new(left: &[&str], right: &[&str]) -> Self {
        let owned = |orders: &[&str]| orders.iter().map(|order| (*order).to_owned()).collect();
        Self {
            left: owned(left),
            right: owned(right),
        }
    }

    /// What `published` holds, or nothing when it says that no record is left.
    fn of(published: &Generation<Option<PublishedCorrelatorRecords>>) -> Option<Self> {
        let records = match &published.value {
            None => return None,
            Some(PublishedCorrelatorRecords::Live(records)) => records,
            Some(PublishedCorrelatorRecords::Sealed(_)) => {
                panic!("a branch of this model never opens a stored copy")
            }
        };
        let orders = |side| {
            let mut orders = Vec::new();
            for record in records.side(side).entries() {
                let [ReorderKeyPart::Utf8(order), ..] = record.key.parts() else {
                    panic!("every record of this model waits under its order");
                };
                orders.push(order.clone());
            }
            orders
        };
        Some(Self {
            left: orders(CorrelatorSide::Left),
            right: orders(CorrelatorSide::Right),
        })
    }
}

/// One batch of records, built outside the model, which arrive together.
#[derive(Clone)]
struct Batch {
    side: CorrelatorSide,
    orders: &'static [&'static str],
    rows: Vec<RuntimeRow>,
}

impl Batch {
    fn new(correlator: &Correlator, side: CorrelatorSide, orders: &'static [&'static str]) -> Self {
        Self {
            side,
            orders,
            rows: correlator.rows(side, 1, orders),
        }
    }

    /// Correlates every record of the batch as the branch task does, one after the other.
    fn arrive(self, state: &mut CorrelatorBranchState, roots: &NewRowRoots) {
        let observed = state.side_inputs(HashMap::default());
        for (row, order) in self.rows.into_iter().zip(self.orders) {
            let message = RelayMessage {
                key: None,
                record: row,
                acks: roots.start(),
            };
            let arriving = CorrelatorPendingMessage::arriving(
                Timestamp::from_unix_nanos(1),
                message,
                observed.clone(),
            );
            let key = Correlator::order_key(order);
            if let Some((left, right)) =
                state.correlate(self.side, CorrelatorMatchPolicy::Earliest, key, arriving)
            {
                left.message.acks.ack_success();
                right.message.acks.ack_success();
            }
        }
    }
}

/// The newest copy a node's store holds of the branch. As the production store does, it never
/// replaces a copy with one of a lower revision.
#[derive(Default)]
struct Store(Mutex<Option<SavedWaits>>);

struct SavedWaits {
    revision: u64,
    /// The orders that waited, or none in the copy that says no record is left.
    waits: Option<Waits>,
}

impl Store {
    /// Saves what the branch published last. A saver encodes the copy it took while the branch
    /// goes on, so it may store that copy long after the branch published a later one.
    async fn save(&self, state: &ReplicatedCorrelatorState, whole: &[Waits]) -> u64 {
        let published = state.generations.load();
        nervix_primitives::task::yield_now().await;
        let saved = SavedWaits {
            revision: published.revision,
            waits: Waits::of(&published),
        };
        if let Some(waits) = &saved.waits {
            assert!(
                whole.contains(waits),
                "a copy holds {waits:?}, which no event left waiting"
            );
        }
        let mut stored = self.0.lock();
        let behind = match &*stored {
            Some(stored) => stored.revision <= saved.revision,
            None => true,
        };
        if behind {
            *stored = Some(saved);
        }
        published.revision
    }
}

/// The branch task: it answers the snapshot task's requests before it takes its next batch, and
/// ends in order once its batches are through: it stops answering, takes its copy back, and only
/// then lets its snapshot task save what was published last.
async fn branch_task(
    publisher: WaitingRecordsPublisher,
    mut state: CorrelatorBranchState,
    roots: NewRowRoots,
    mut batches: VecDeque<Batch>,
    mut requests: mpsc::Receiver<ProcessorSnapshotRequest>,
    stop: watch::Sender<bool>,
) {
    while !batches.is_empty() {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            request = requests.recv() => {
                let answer = request.assured("the snapshot task runs until the branch stops it");
                publisher.publish(&mut state);
                answer
                    .send(Ok(()))
                    .discarded("a snapshot task that was stopped no longer waits for the answer");
            }
            () = nervix_primitives::task::yield_now() => {
                let batch = batches.pop_front().verified("the loop condition found a batch");
                batch.arrive(&mut state, &roots);
                publisher.changed();
            }
        }
    }
    requests.close();
    while let Some(answer) = requests.recv().await {
        nervix_primitives::task::consume_budget().await;
        answer
            .send(Ok(()))
            .discarded("a snapshot task that was stopped no longer waits for the answer");
    }
    publisher.withdraw();
    stop.send_replace(true);
}

/// What the snapshot task does next.
enum SnapshotStep {
    /// It saves what the branch published last.
    Save,
    /// It asks the branch to publish what changed since.
    Request,
    /// It looks again at what the branch changed or published.
    Look,
    /// The branch ended.
    Stop,
}

/// The snapshot task: it asks a changed branch to publish and saves what the branch published. Its
/// two intervals decide which of the two comes next, so several publications can lie between two
/// saves. Once the branch stops it, it saves the last publication.
async fn snapshot_task(
    state: Arc<ReplicatedCorrelatorState>,
    store: Arc<Store>,
    whole: Arc<Vec<Waits>>,
    requests: mpsc::Sender<ProcessorSnapshotRequest>,
    mut stop: watch::Receiver<bool>,
) {
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut changed = pin!(state.generations.changed().notified());
        changed.as_mut().enable();
        let changes = state.generations.is_live_dirty();
        let unsaved = state.generations.holds_unsaved_publication();
        let step = nervix_primitives::select! {
            stopped = stop.wait_for(|stopped| *stopped) => {
                stopped.assured("the branch stops its snapshot task before it ends");
                SnapshotStep::Stop
            }
            () = nervix_primitives::task::yield_now(), if unsaved => SnapshotStep::Save,
            () = nervix_primitives::task::yield_now(), if changes => SnapshotStep::Request,
            () = &mut changed => SnapshotStep::Look,
        };
        match step {
            SnapshotStep::Save => {
                let saved = store.save(&state, &whole).await;
                state.generations.record_persisted(saved);
            }
            SnapshotStep::Request => {
                state
                    .request_publication(&requests)
                    .await
                    .discarded("a branch that ends answers no request, and stops this task next");
            }
            SnapshotStep::Look => {}
            SnapshotStep::Stop => break,
        }
    }
    assert!(
        !state.generations.is_live_dirty(),
        "a branch that ended in order leaves nothing to publish"
    );
    store.save(&state, &whole).await;
}

/// Records arrive and pair while the snapshot task and an answer to a replica save copies, and
/// then the branch ends in order. Every batch changes both sides, so a copy that mixed two events
/// would hold a pair of sides no event left.
fn saved_copies_racing_batches_and_an_orderly_end(correlator: &Correlator, batches: &[Batch]) {
    let whole = Arc::new(vec![
        Waits::new(&[], &["1"]),
        Waits::new(&["2"], &[]),
        Waits::new(&[], &["3"]),
    ]);
    let publication = Arc::new(ReplicatedCorrelatorState::from_generations(
        correlator.placement(0),
        PublishedGenerations::restored(0, None),
    ));
    let publisher = WaitingRecordsPublisher {
        publication: publication.clone(),
        layout: correlator.layout.clone(),
        incarnation: 1,
    };
    let tracker = Arc::new(AckRootTracker::default());
    let roots = NewRowRoots::new(tracker.clone());
    let mut state = CorrelatorBranchState::default();
    let mut batches = batches.iter().cloned().collect::<VecDeque<_>>();
    let first = batches.pop_front().assured("the model has three batches");
    first.arrive(&mut state, &roots);
    publisher.publish(&mut state);
    let store = Arc::new(Store::default());
    shuttle::future::block_on(async {
        let (requests, served) = mpsc::channel(1);
        let (stop, stopped) = watch::channel(false);
        let saving = nervix_primitives::task::spawn(snapshot_task(
            publication.clone(),
            store.clone(),
            whole.clone(),
            requests,
            stopped,
        ));
        let answering = nervix_primitives::task::spawn({
            let (publication, store) = (publication.clone(), store.clone());
            async move {
                for _ in 0..REPLICA_ANSWERS {
                    nervix_primitives::task::consume_budget().await;
                    store.save(&publication, &whole).await;
                }
            }
        });
        branch_task(publisher, state, roots, batches, served, stop).await;
        saving.await.assured(MODEL_TASK_JOINS);
        answering.await.assured(MODEL_TASK_JOINS);
    });
    let stored = store.0.lock();
    let stored = stored
        .as_ref()
        .assured("the snapshot task saves the last publication before it ends");
    assert_eq!(
        stored.waits, None,
        "a branch that ended in order left records behind for the next one"
    );
    assert_eq!(stored.revision, publication.generations.load().revision);
}

#[test]
fn shuttle_saved_copies_hold_whole_events_and_an_orderly_end_leaves_no_record() {
    let mut correlator = Correlator::orders_and_payments();
    correlator.branch = None;
    let batches = [
        Batch::new(&correlator, CorrelatorSide::Right, &["1"]),
        Batch::new(&correlator, CorrelatorSide::Left, &["1", "2"]),
        Batch::new(&correlator, CorrelatorSide::Right, &["2", "3"]),
    ];
    let correlator = Arc::new(correlator);
    // The snapshot task selects its next step fairly, as the production one does. Fair select
    // polling requests modeled random data, which a depth-first search cannot supply.
    let model = move || saved_copies_racing_batches_and_an_orderly_end(&correlator, &batches);
    check_random(model.clone(), SCHEDULES);
    check_pct(model, SCHEDULES, PCT_DEPTH);
}
