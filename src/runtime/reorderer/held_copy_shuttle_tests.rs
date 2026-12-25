//! A reorderer branch's copies against the task that stores them, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** Two ordering invariants of the copies. Whenever the checkpoint writer reads a copy,
//!   the copy holds exactly what the branch's routes held at the end of one of its events, no copy
//!   shows an earlier event than the copy before it, and the last event is always stored. And once
//!   a branch that ends gracefully refuses the rows it still holds, the last copy stored of it
//!   holds none of them, and no copy is stored afterwards.
//! - **Depends on.** The production branch runtime, held-row copy, publication requests and ending
//!   of a snapshot task, and the Shuttle runner of the model harness.
//! - **Must not know.** How a copy is encoded, or where a node keeps it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::pin;

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::sync::{mpsc, watch};

use super::{
    tests::{AUDIT, HeldBranch, LATE, LIFETIME, ReordererNode, Row, by_rank, row_of},
    *,
};
use crate::{
    runtime::processor_branch_task::{
        ProcessorSnapshotRequest, ProcessorSnapshotTask, stop_processor_snapshot_task,
    },
    runtime_ack::AckOutcome,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// What the branch held at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Held {
    next_arrival_sequence: u64,
    /// The identities of the rows each route held, in the order they arrived.
    routes: Vec<Vec<i64>>,
}

/// A copy the checkpoint writer stored.
#[derive(Debug, Clone, PartialEq, Eq)]
struct StoredCopy {
    revision: u64,
    /// What the copy holds, or nothing for the copy of a branch that ended.
    held: Option<Held>,
}

/// Reads `generation` one batch at a time, as an encoder does, while every other task may run
/// between two batches.
async fn read(generation: &ReordererGeneration) -> Held {
    let mut batches = Vec::new();
    for held in generation.batches.entries() {
        nervix_primitives::task::yield_now().await;
        let mut rows = Vec::new();
        for row in 0..held.batch.batch().num_rows() {
            rows.push(row_of(&held.batch, row).id);
        }
        batches.push(rows);
    }
    let mut routes = Vec::new();
    for route in &generation.routes {
        let first = batches
            .len()
            .checked_sub(route.batches)
            .assured("a route holds the end of what the fullest route holds");
        routes.push(batches[first..].concat());
    }
    Held {
        next_arrival_sequence: generation.next_arrival_sequence,
        routes,
    }
}

/// Stores the copy published last, unless it is stored already.
async fn store_newest(state: &ReplicatedReordererState, stored: &watch::Sender<Vec<StoredCopy>>) {
    let published = state.generations.load();
    if published.revision <= state.generations.last_persisted_lsm() {
        return;
    }
    let held = match &published.value {
        Some(generation) => Some(read(generation).await),
        None => None,
    };
    let revision = published.revision;
    stored.send_modify(|copies| copies.push(StoredCopy { revision, held }));
    state.generations.record_persisted(revision);
}

/// The checkpoint writer's loop as the runtime runs it for every branch: it registers for the
/// branch's wake before it reads anything, asks the branch to publish while the branch is changed,
/// stores each new copy, and once the branch has stopped stores what was published last.
async fn checkpoint_writer(
    state: Arc<ReplicatedReordererState>,
    requests: mpsc::Sender<ProcessorSnapshotRequest>,
    mut stopped: watch::Receiver<bool>,
    stored: watch::Sender<Vec<StoredCopy>>,
) {
    loop {
        let mut changed = pin!(state.generations.changed().notified());
        changed.as_mut().enable();
        state
            .request_publication(Some(&requests))
            .await
            .discarded("a branch that stops takes no request and publishes its last state itself");
        if state.generations.holds_unsaved_publication() {
            store_newest(&state, &stored).await;
            continue;
        }
        nervix_primitives::select! {
            biased;
            _ = stopped.changed() => break,
            () = changed => {}
        }
    }
    store_newest(&state, &stored).await;
}

/// What happens to a branch of two routes, one event at a time.
#[derive(Debug, Clone, Copy)]
enum Event {
    /// A batch with this many rows arrives, and both routes hold it.
    Batch(usize),
    /// The route at this place releases every row it holds.
    Release(usize),
}

/// The events of the branch. What its routes hold differs after each of them.
const EVENTS: [Event; 5] = [
    Event::Batch(2),
    Event::Release(0),
    Event::Batch(1),
    Event::Release(1),
    Event::Release(0),
];

impl Event {
    /// Runs this event on `branch`, and does to `held` what it does to the branch.
    async fn run(self, branch: &mut HeldBranch, held: &mut Held) {
        match self {
            Self::Batch(rows) => {
                let first = held.next_arrival_sequence;
                let mut arriving = Vec::with_capacity(rows);
                for sequence in (first..).take(rows) {
                    let id = i64::try_from(sequence).assured("a model holds a few rows");
                    arriving.push(Row { id, rank: -id });
                    for route in &mut held.routes {
                        route.push(id);
                    }
                    held.next_arrival_sequence =
                        sequence.checked_add(1).assured("a model holds a few rows");
                }
                branch.hand(&arriving).await;
            }
            Self::Release(route) => {
                branch.release(route);
                held.routes[route].clear();
            }
        }
        assert_eq!(branch.held_ids(), held.routes, "after {self:?}");
    }
}

/// The branch task: it runs every event of [`EVENTS`], publishes when the writer asks between two
/// of them, and returns what its routes held at the end of each, once nobody asks any more.
async fn serve_branch(
    mut branch: HeldBranch,
    mut requests: mpsc::Receiver<ProcessorSnapshotRequest>,
) -> Vec<Held> {
    let mut held = Held {
        next_arrival_sequence: 0,
        routes: vec![Vec::new(), Vec::new()],
    };
    let mut ends = Vec::with_capacity(EVENTS.len());
    let mut events = EVENTS.into_iter();
    let mut next = events.next();
    loop {
        nervix_primitives::select! {
            biased;
            request = requests.recv() => {
                let Some(answer) = request else {
                    return ends;
                };
                let published = branch.branch.snapshot_processor_live_state(&by_rank());
                answer
                    .send(published)
                    .assured("the writer waits for the publication it asked for");
            }
            () = std::future::ready(()), if next.is_some() => {
                let event = next.verified("the branch's guard has just found an event");
                event.run(&mut branch, &mut held).await;
                ends.push(held.clone());
                next = events.next();
            }
        }
        nervix_primitives::task::yield_now().await;
    }
}

/// The branch takes and releases rows while the writer asks for its copies and reads them. The
/// check ends once the writer has stored what the last event left: a missed wake would leave it
/// waiting for a changed branch, which Shuttle reports as a deadlock.
fn a_checkpoint_writer_racing_batches_and_releases() {
    shuttle::future::block_on(async {
        let node = ReordererNode::new(&[LATE, AUDIT]);
        let mut branch = node.appeared(&None, LIFETIME).await;
        let publication = Arc::clone(branch.copy().publication());
        let (requests, served) = mpsc::channel(1);
        let (stopping, stopped) = watch::channel(false);
        let (storing, mut stored) = watch::channel(Vec::new());
        let writer = nervix_primitives::task::spawn(checkpoint_writer(
            publication,
            requests,
            stopped,
            storing,
        ));
        let branch = nervix_primitives::task::spawn(serve_branch(branch, served));
        let last = Held {
            next_arrival_sequence: 3,
            routes: vec![Vec::new(), Vec::new()],
        };
        let copies = stored
            .wait_for(|copies: &Vec<StoredCopy>| match copies.last() {
                Some(copy) => copy.held.as_ref() == Some(&last),
                None => false,
            })
            .await
            .assured("the writer stores copies until it is stopped")
            .clone();
        stopping.send_replace(true);
        writer.await.assured(MODEL_TASK_JOINS);
        let ends = branch.await.assured(MODEL_TASK_JOINS);

        let mut earliest = 0;
        let mut revision = 0;
        for copy in copies {
            let held = copy
                .held
                .assured("a running branch publishes what it holds");
            let end = ends
                .iter()
                .position(|end| *end == held)
                .assured("a copy holds what the routes held at the end of one event");
            assert!(
                end >= earliest,
                "a copy shows an earlier event than the copy before it"
            );
            assert!(copy.revision > revision, "a copy is stored once");
            earliest = end;
            revision = copy.revision;
        }
    });
}

#[test]
fn shuttle_a_stored_copy_of_held_rows_shows_the_end_of_one_event() {
    check_interleavings(a_checkpoint_writer_racing_batches_and_releases);
}

/// A branch whose rows are published, and may be stored, takes one more batch and ends gracefully
/// while the writer asks for the next copy, reads one or stores one. The source of the last batch
/// hears that its row was refused only once the last stored copy holds no row, and nothing is
/// stored after that.
fn a_graceful_end_racing_the_checkpoint_writer() {
    shuttle::future::block_on(async {
        let node = ReordererNode::new(&[LATE]);
        let mut branch = node.appeared(&None, LIFETIME).await;
        let (requests, mut served) = mpsc::channel(1);
        let (stopping, stopped) = watch::channel(false);
        let (storing, stored) = watch::channel(Vec::new());
        let writer = nervix_primitives::task::spawn(checkpoint_writer(
            Arc::clone(branch.copy().publication()),
            requests,
            stopped,
            storing,
        ));
        let (acknowledgement, answer) = AckSet::root();
        let source = nervix_primitives::task::spawn({
            let stored = stored.clone();
            async move {
                let outcome = answer.wait().await;
                assert!(matches!(outcome, AckOutcome::NoAck(_)), "{outcome:?}");
                stored.borrow().clone()
            }
        });
        let ending = nervix_primitives::task::spawn(async move {
            branch.hand(&Row::numbered(0, &[3, 1])).await;
            let request: ProcessorSnapshotRequest = served
                .recv()
                .await
                .assured("the writer asks a changed branch for its rows");
            request
                .send(branch.branch.snapshot_processor_live_state(&by_rank()))
                .assured("the writer waits for the publication it asked for");
            branch
                .hand_with(&Row::numbered(2, &[2]), vec![acknowledgement])
                .await;
            let mut snapshot = ProcessorSnapshotTask {
                shutdown_tx: stopping,
                task: Some(writer),
                requests: Some(served),
            };
            stop_processor_snapshot_task(&mut branch.branch, &by_rank(), &mut snapshot, None).await;
            // The rows the branch still holds are refused as the branch is dropped.
        });
        let at_refusal = source.await.assured(MODEL_TASK_JOINS);
        ending.await.assured(MODEL_TASK_JOINS);
        let last = at_refusal
            .last()
            .assured("a branch that published rows stores its last state");
        assert_eq!(
            last.held, None,
            "a stored copy brings back a row its source was told to send again"
        );
        assert_eq!(
            *stored.borrow(),
            at_refusal,
            "a copy was stored after the branch refused its rows"
        );
    });
}

#[test]
fn shuttle_no_copy_holds_a_row_a_graceful_end_refused() {
    check_interleavings(a_graceful_end_racing_the_checkpoint_writer);
}
