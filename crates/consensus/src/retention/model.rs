//! A model node that drives the production retention pass, shared by its unit tests and its
//! Shuttle checks.
//!
//! Layer: test harness.
//!
//! - **Owns.** A node's announcements to retention, how the model answers retention's requests,
//!   and the record of what retention asked for.
//! - **Depends on.** The production retention pass and observations and the store's log size.
//! - **Must not know.** Raft, durable storage, or how the covered suffix is measured.
//!
//! Only Raft is modeled: its snapshot announcements come from a watch adapted the way the running
//! node adapts Raft's snapshot progress, and its snapshot and purge requests and the store's scan
//! are recorded. The model announces what the running node announces, in the same order: the
//! store's counters first, then the announcement. It has no clock.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::io;

use futures_util::StreamExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{Arc, blocking::Mutex, watch},
    task,
};

use super::{
    Core, NodeObservations, RetentionActions, RetentionObservations, SnapshotAnnouncements, Woken,
    retain,
};
use crate::storage::{RetainedLogSize, SnapshotThreshold};

pub(super) const MODEL_TASKS_JOIN: &str =
    "a model task panics only when an assertion fails, which fails the check first";

const STEPS_ANNOUNCED: &str = "the model keeps the sender of its steps for the whole check";

/// The bytes appended since the completed snapshot at which the model asks for a snapshot.
pub(super) const SNAPSHOT_THRESHOLD: u64 = 100;

/// The bytes the model log retains when a check starts, enough for every removal a check makes.
const RETAINED_AT_START: u64 = 1 << 20;

/// What the model node announces to retention: the store's appended bytes and removals, and Raft's
/// completed snapshots, until Raft stops.
pub(super) struct Node {
    threshold: SnapshotThreshold,
    retained: RetainedLogSize,
    snapshots: Mutex<Option<watch::Sender<Option<u64>>>>,
}

impl Node {
    pub(super) fn with_snapshot(snapshot: Option<u64>) -> Arc<Self> {
        Arc::new(Self {
            threshold: SnapshotThreshold::opened(SNAPSHOT_THRESHOLD),
            retained: RetainedLogSize::modeled(RETAINED_AT_START),
            snapshots: Mutex::new(Some(watch::channel(snapshot).0)),
        })
    }

    /// A durable append of `bytes`, counted as the store counts it.
    pub(super) fn append(&self, bytes: u64) {
        self.threshold.appended(bytes);
    }

    /// A sealed snapshot generation that covers the first `bytes` appended since the last one.
    pub(super) fn seal(&self, bytes: u64) {
        self.threshold.sealed(bytes);
    }

    /// A durable removal of `bytes`, purge or truncation, announced as the store announces it.
    pub(super) fn remove(&self, bytes: u64) {
        let left = self
            .retained
            .bytes()
            .checked_sub(bytes)
            .assured("a check removes less than the model log retains at its start");
        self.retained.modeled_removal(left, bytes);
    }

    pub(super) fn complete_snapshot(&self, index: u64) {
        if let Some(snapshots) = self.snapshots.lock().as_ref() {
            snapshots.send_replace(Some(index));
        }
    }

    /// Raft stops, and what announced its snapshots with it.
    pub(super) fn stop(&self) {
        let snapshots = self.snapshots.lock().take();
        drop(snapshots);
    }

    /// The model's snapshot announcements, adapted the way `SnapshotAnnouncements::of` adapts
    /// Raft's snapshot progress: subscribe, then read the completed snapshot.
    fn snapshot_announcements(&self) -> SnapshotAnnouncements<'static> {
        let receiver = match self.snapshots.lock().as_ref() {
            Some(snapshots) => snapshots.subscribe(),
            None => watch::channel(None).1,
        };
        let completed = *receiver.borrow();
        let following = futures_util::stream::unfold(receiver, |mut receiver| async move {
            receiver.changed().await.ok()?;
            let index = *receiver.borrow();
            Some((index, receiver))
        })
        .boxed();
        SnapshotAnnouncements {
            completed,
            following,
        }
    }
}

/// What retention asked for, in the order it asked.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Steps {
    /// Passes that began, the first one included.
    pub(super) passes: u32,
    pub(super) snapshot_requests: u32,
    /// The completed snapshot each measurement of the covered log read back from, failed ones
    /// included.
    pub(super) measurements: Vec<u64>,
    pub(super) purges: Vec<u64>,
}

/// How the model answers retention.
#[derive(Default)]
pub(super) struct Answers {
    /// The boundary each measurement that succeeds answers.
    pub(super) boundary: Option<u64>,
    /// Holds the first measurement while the gate is closed.
    pub(super) first_measurement: Option<watch::Receiver<bool>>,
    /// Fails the first measurement, as a read of a damaged log fails.
    pub(super) failing_first_measurement: bool,
    /// Answers every snapshot and purge request as a Raft whose core has stopped does.
    pub(super) raft_stopped: bool,
}

/// Records what retention asks for and answers it as `answers` says.
struct Actions {
    steps: Arc<watch::Sender<Steps>>,
    answers: Answers,
}

impl Actions {
    fn raft(&self) -> Core {
        if self.answers.raft_stopped {
            Core::Stopped
        } else {
            Core::Running
        }
    }
}

impl RetentionActions for Actions {
    async fn request_snapshot(&mut self) -> Core {
        self.steps.send_modify(|steps| steps.snapshot_requests += 1);
        self.raft()
    }

    async fn covered_boundary(&mut self, snapshot_index: u64) -> io::Result<Option<u64>> {
        self.steps
            .send_modify(|steps| steps.measurements.push(snapshot_index));
        if let Some(mut gate) = self.answers.first_measurement.take() {
            gate.wait_for(|open| *open).await.assured(STEPS_ANNOUNCED);
        }
        if std::mem::take(&mut self.answers.failing_first_measurement) {
            return Err(io::Error::other("the model's damaged log"));
        }
        Ok(self.answers.boundary)
    }

    async fn purge(&mut self, upto: u64) -> Core {
        self.steps.send_modify(|steps| steps.purges.push(upto));
        self.raft()
    }
}

/// Counts the passes of a retention whose observations are `inner`.
struct CountedObservations<'a> {
    inner: NodeObservations<'a, ()>,
    steps: Arc<watch::Sender<Steps>>,
}

impl RetentionObservations for CountedObservations<'_> {
    fn snapshot_index(&self) -> Option<u64> {
        self.steps.send_modify(|steps| steps.passes += 1);
        self.inner.snapshot_index()
    }

    fn reached_snapshot_threshold(&self) -> bool {
        self.inner.reached_snapshot_threshold()
    }

    async fn changed(&mut self) -> Option<Woken> {
        self.inner.changed().await
    }
}

/// The retention of a model node, running until its Raft stops, and what it asked for.
pub(super) struct Running {
    retention: task::JoinHandle<()>,
    steps: watch::Receiver<Steps>,
}

impl Running {
    /// Start the retention of `node`, which subscribes to its announcements as it starts, the way
    /// the running node's retention task does.
    pub(super) fn start(node: &Arc<Node>, answers: Answers) -> Self {
        let steps = Arc::new(watch::channel(Steps::default()).0);
        let observed = steps.subscribe();
        let mut actions = Actions {
            steps: steps.clone(),
            answers,
        };
        let node = node.clone();
        let retention = task::spawn(async move {
            let mut observations = CountedObservations {
                inner: NodeObservations::begin(&node.threshold, &node.retained, &(), || {
                    node.snapshot_announcements()
                }),
                steps,
            };
            retain(&mut observations, &mut actions).await;
        });
        Self {
            retention,
            steps: observed,
        }
    }

    pub(super) async fn until(&mut self, reached: impl FnMut(&Steps) -> bool) -> Steps {
        self.steps
            .wait_for(reached)
            .await
            .assured(STEPS_ANNOUNCED)
            .clone()
    }

    /// Wait for retention to end on its own, and return everything it asked for.
    pub(super) async fn ended(self) -> Steps {
        self.retention.await.assured(MODEL_TASKS_JOIN);
        self.steps.borrow().clone()
    }

    /// Stop the node's Raft, wait for retention to end, and return everything it asked for.
    pub(super) async fn stop(self, node: &Node) -> Steps {
        node.stop();
        self.ended().await
    }
}
