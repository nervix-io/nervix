//! What a node keeps of its Raft log, and when it replaces the log with a snapshot.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The snapshot cadence, the covered-log retention bounds, and the retained-byte cap
//!   that holds new mutations back when reclamation cannot keep up.
//! - **Depends on.** OpenRaft's snapshot and purge triggers and its snapshot progress, and the
//!   consensus store's log size and its announcements.
//! - **Must not know.** What a replicated command means, or which node should lead.
//!
//! Only entries a durable snapshot already covers are ever purged, so a failed or incomplete
//! snapshot build leaves every entry the node still needs in place.
//!
//! Retention acts when the log changes, never on a schedule. The store announces when the bytes
//! appended since the completed snapshot cross the snapshot byte threshold, and when a removal
//! finishes; Raft announces each completed snapshot. A pass asks for a snapshot once the threshold
//! is reached, and measures the covered suffix only after a snapshot completed or a removal
//! finished, because nothing else changes it. Between those moments the task waits and does
//! nothing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{io, time::Duration};

use futures_util::{FutureExt as _, StreamExt as _, stream::BoxStream};
use meticulous::ResultExt as _;
use nervix_primitives::sync::watch;
use tracing::{debug, info, warn};

use crate::{
    AppendStreamOpenRecorder, NervixRaft,
    storage::{FjallStore, RetainedLogSize, SnapshotThreshold},
};

/// What a node keeps of its Raft log, and when it snapshots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftRetentionPolicy {
    /// Committed entries since the completed snapshot that start a new one.
    pub snapshot_entry_threshold: u64,
    /// Appended bytes since the completed snapshot that start a new one.
    pub snapshot_byte_threshold: u64,
    /// Snapshot-covered entries the node keeps.
    pub covered_entries_retained: u64,
    /// Snapshot-covered bytes the node keeps. Whichever bound is reached first decides.
    pub covered_bytes_retained: u64,
    /// The retained log size above which new mutations wait for reclamation.
    pub retained_log_cap_bytes: u64,
    /// How long a mutation waits for reclamation before it fails.
    pub retention_admission_timeout: Duration,
}

impl RaftRetentionPolicy {
    /// The policy of the given bounds, with the reclamation wait the retention machinery owns.
    pub(crate) fn with_bounds(
        snapshot_entry_threshold: u64,
        snapshot_byte_threshold: u64,
        covered_entries_retained: u64,
        covered_bytes_retained: u64,
        retained_log_cap_bytes: u64,
        operations: &crate::RaftOperationSettings,
    ) -> Self {
        Self {
            snapshot_entry_threshold,
            snapshot_byte_threshold,
            covered_entries_retained,
            covered_bytes_retained,
            retained_log_cap_bytes,
            retention_admission_timeout: *operations.retention_admission_timeout.value(),
        }
    }
}

impl Default for RaftRetentionPolicy {
    /// The policy of the retention settings' defaults.
    fn default() -> Self {
        crate::RaftRetentionSettings::default().policy(&crate::RaftOperationSettings::default())
    }
}

/// Whether a byte-threshold snapshot build has been asked for, and what the node had completed
/// when it was.
///
/// A node has no completed snapshot until its first build finishes, so the completed snapshot it
/// was asked for is itself optional. Keeping that absence distinct from an index means the request
/// issued before any snapshot completed never counts as the request for the snapshot at index
/// zero, which would leave the byte threshold unable to ask again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnapshotTrigger {
    /// No build has been asked for since the completed snapshot last changed.
    NotRequested,
    /// A build was asked for while `completed` was this node's completed snapshot.
    Requested { completed: Option<u64> },
}

impl SnapshotTrigger {
    /// Whether a build has already been asked for while `completed` was the completed snapshot,
    /// which is what keeps a build in progress from being asked for again on every pass.
    fn already_requested_for(self, completed: Option<u64>) -> bool {
        match self {
            Self::NotRequested => false,
            Self::Requested {
                completed: requested,
            } => requested == completed,
        }
    }
}

/// Whether Raft's core still runs after a request to it. A request is refused only once the core
/// stopped, after a shutdown or a fatal storage error, which ends retention with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Core {
    Running,
    Stopped,
}

/// What woke a retention pass. Changes that arrive while a pass runs merge into the next one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Woken {
    /// A removal finished since the previous pass, so the covered suffix may have changed.
    removal: bool,
}

/// What retention reads of its node and waits on.
trait RetentionObservations {
    /// The index of the node's completed snapshot, or none before its first one.
    fn snapshot_index(&self) -> Option<u64>;

    /// Whether the bytes appended since the completed snapshot have reached the threshold.
    fn reached_snapshot_threshold(&self) -> bool;

    /// Completes once a snapshot completed, the appended bytes crossed the snapshot byte threshold
    /// or a removal finished since the observations began or last completed. It answers `None`
    /// once Raft stopped, so retention has nothing more to do.
    async fn changed(&mut self) -> Option<Woken>;
}

/// What a retention pass asks of Raft and reads of the stored log.
trait RetentionActions {
    /// Ask Raft to build a snapshot.
    async fn request_snapshot(&mut self) -> Core;

    /// The highest index that may be purged so the covered log stays inside its bounds, read from
    /// the stored log back from `snapshot_index`. `None` means the covered log is inside them.
    async fn covered_boundary(&mut self, snapshot_index: u64) -> io::Result<Option<u64>>;

    /// Ask Raft to purge the covered log up to and including `upto`.
    async fn purge(&mut self, upto: u64) -> Core;
}

/// Keeps one node's snapshot cadence and covered log inside its policy until its Raft stops.
///
/// The observations begin before the first read, so a change between a read and the wait for the
/// next change still wakes the task. A pass decides from what it reads, never from what woke it,
/// and the changes that arrive while it runs cost exactly one more pass.
async fn retain(
    observations: &mut impl RetentionObservations,
    actions: &mut impl RetentionActions,
) {
    let mut trigger = SnapshotTrigger::NotRequested;
    // The snapshot the covered suffix was last measured against; none before the first pass.
    let mut measured: Option<Option<u64>> = None;
    let mut woken = Woken::default();
    loop {
        nervix_primitives::task::consume_budget().await;
        let snapshot_index = observations.snapshot_index();
        if !trigger.already_requested_for(snapshot_index)
            && observations.reached_snapshot_threshold()
        {
            if actions.request_snapshot().await == Core::Stopped {
                return;
            }
            trigger = SnapshotTrigger::Requested {
                completed: snapshot_index,
            };
        }
        if woken.removal || measured != Some(snapshot_index) {
            measured = Some(snapshot_index);
            if let Some(snapshot_index) = snapshot_index
                && purge_covered_suffix(actions, snapshot_index).await == Core::Stopped
            {
                return;
            }
        }
        match observations.changed().await {
            Some(next) => woken = next,
            None => return,
        }
    }
}

/// Purge the part of the covered log that exceeds the retained byte bound.
///
/// OpenRaft's own policy already keeps the covered entry count inside its bound. This adds the
/// byte bound, and OpenRaft still refuses to purge anything the snapshot does not cover. A
/// measurement that fails is reported and not retried: only a device error or corrupt data fails
/// that read while the node runs, and the next snapshot or removal measures again.
async fn purge_covered_suffix(actions: &mut impl RetentionActions, snapshot_index: u64) -> Core {
    let retained = match actions.covered_boundary(snapshot_index).await {
        Ok(retained) => retained,
        Err(error) => {
            warn!(%error, "raft log retention could not measure its covered suffix");
            return Core::Running;
        }
    };
    let Some(purge_upto) = retained else {
        return Core::Running;
    };
    actions.purge(purge_upto).await
}

/// What a node announces to its retention: the store's announcements of its appended bytes
/// crossing the snapshot threshold and of each durable removal, and Raft's announcements of each
/// completed snapshot.
struct NodeObservations<'a, Recorder> {
    threshold: &'a SnapshotThreshold,
    recorder: &'a Recorder,
    /// The index of the completed snapshot as Raft last announced it.
    snapshot_index: Option<u64>,
    /// The index of each snapshot Raft completes from now on, ending when Raft's core stops. Raft's
    /// snapshot progress changes only when the persisted snapshot changes, where its complete
    /// metrics would wake the task on every report, heartbeats included.
    snapshots: BoxStream<'a, Option<u64>>,
    threshold_crossings: watch::Receiver<()>,
    removals: watch::Receiver<()>,
}

/// The index of the snapshot Raft has completed, as read once its announcements were subscribed to,
/// and the index of each one it completes from then on, ending when Raft's core stops.
struct SnapshotAnnouncements<'a> {
    completed: Option<u64>,
    following: BoxStream<'a, Option<u64>>,
}

/// Which announcement woke a waiting pass.
enum Announced {
    /// A snapshot completed, with its index, or Raft's core stopped.
    Snapshot(Option<Option<u64>>),
    ThresholdCrossing,
    Removal,
}

impl<'a, Recorder> NodeObservations<'a, Recorder> {
    /// Subscribe to the store's announcements, then to Raft's through `snapshots`, which reads the
    /// completed snapshot only once it subscribed. Nothing is read before every subscription.
    fn begin(
        threshold: &'a SnapshotThreshold,
        retained: &RetainedLogSize,
        recorder: &'a Recorder,
        snapshots: impl FnOnce() -> SnapshotAnnouncements<'a>,
    ) -> Self {
        let threshold_crossings = threshold.threshold_crossings();
        let removals = retained.subscribe_removals();
        let SnapshotAnnouncements {
            completed,
            following,
        } = snapshots();
        Self {
            threshold,
            recorder,
            snapshot_index: completed,
            snapshots: following,
            threshold_crossings,
            removals,
        }
    }
}

impl SnapshotAnnouncements<'static> {
    /// Raft's snapshot progress, which changes only when the persisted snapshot changes and closes
    /// when Raft's core stops.
    fn of(raft: &NervixRaft) -> Self {
        let progress = raft.watch_snapshot_progress();
        let completed = progress.get().map(|log_id| log_id.index);
        let following = futures_util::stream::unfold(progress, |mut progress| async move {
            progress.changed().await.ok()?;
            let index = progress.get().map(|log_id| log_id.index);
            Some((index, progress))
        })
        .boxed();
        Self {
            completed,
            following,
        }
    }
}

impl<Recorder: AppendStreamOpenRecorder> RetentionObservations for NodeObservations<'_, Recorder> {
    fn snapshot_index(&self) -> Option<u64> {
        self.snapshot_index
    }

    fn reached_snapshot_threshold(&self) -> bool {
        self.threshold.reached_snapshot_threshold()
    }

    async fn changed(&mut self) -> Option<Woken> {
        const STORE_ANNOUNCES: &str = "the store keeps the sender of every receiver it hands out, \
                                       and retention borrows it for as long as it runs";
        let announced = nervix_primitives::select! {
            completed = self.snapshots.next() => Announced::Snapshot(completed),
            crossed = self.threshold_crossings.changed() => {
                crossed.assured(STORE_ANNOUNCES);
                Announced::ThresholdCrossing
            }
            removed = self.removals.changed() => {
                removed.assured(STORE_ANNOUNCES);
                Announced::Removal
            }
        };
        let removed = match announced {
            Announced::Snapshot(completed) => {
                self.snapshot_index = completed?;
                false
            }
            Announced::ThresholdCrossing => false,
            Announced::Removal => true,
        };
        // What was announced beside the change that woke the task merges into this pass instead of
        // waking another: a snapshot completed meanwhile is read now, and a crossing or a removal is
        // marked as seen.
        if let Some(completed) = self.snapshots.next().now_or_never() {
            self.snapshot_index = completed?;
        }
        let removed_beside = self.removals.has_changed().assured(STORE_ANNOUNCES);
        self.removals.mark_unchanged();
        self.threshold_crossings.mark_unchanged();
        self.recorder.record_retention_wake();
        Some(Woken {
            removal: removed || removed_beside,
        })
    }
}

/// The snapshot and purge requests a running node makes, and its stored log.
struct NodeActions<'a, Recorder> {
    raft: &'a NervixRaft,
    store: &'a FjallStore,
    policy: &'a RaftRetentionPolicy,
    recorder: &'a Recorder,
}

impl<Recorder: AppendStreamOpenRecorder> RetentionActions for NodeActions<'_, Recorder> {
    async fn request_snapshot(&mut self) -> Core {
        if self.raft.trigger().snapshot().await.is_err() {
            return Core::Stopped;
        }
        info!(
            bytes = self.store.snapshot_threshold().since_snapshot(),
            "raft snapshot requested by the retained byte threshold"
        );
        Core::Running
    }

    async fn covered_boundary(&mut self, snapshot_index: u64) -> io::Result<Option<u64>> {
        self.recorder.record_retention_measurement();
        self.store
            .covered_retention_boundary(
                snapshot_index,
                self.policy.covered_entries_retained,
                self.policy.covered_bytes_retained,
            )
            .await
    }

    async fn purge(&mut self, upto: u64) -> Core {
        if self.raft.trigger().purge_log(upto).await.is_err() {
            return Core::Stopped;
        }
        debug!(
            purge_upto = upto,
            "raft log purge requested by the retention bound"
        );
        Core::Running
    }
}

/// Keeps one node's snapshot cadence and log retention inside the configured policy.
pub(crate) struct RetentionTask<Recorder> {
    raft: NervixRaft,
    store: FjallStore,
    policy: RaftRetentionPolicy,
    /// What a test harness counts of the task's passes; nothing outside test builds.
    recorder: Recorder,
}

impl<Recorder: AppendStreamOpenRecorder> RetentionTask<Recorder> {
    pub(crate) fn new(
        raft: NervixRaft,
        store: FjallStore,
        policy: RaftRetentionPolicy,
        recorder: Recorder,
    ) -> Self {
        Self {
            raft,
            store,
            policy,
            recorder,
        }
    }

    pub(crate) async fn run(self) {
        let mut observations = NodeObservations::begin(
            self.store.snapshot_threshold(),
            self.store.retained_log_size(),
            &self.recorder,
            || SnapshotAnnouncements::of(&self.raft),
        );
        let mut actions = NodeActions {
            raft: &self.raft,
            store: &self.store,
            policy: &self.policy,
            recorder: &self.recorder,
        };
        retain(&mut observations, &mut actions).await;
    }
}

#[cfg(test)]
mod tests {
    use super::SnapshotTrigger;

    #[test]
    fn a_node_that_has_asked_for_nothing_has_asked_for_no_completed_snapshot() {
        let trigger = SnapshotTrigger::NotRequested;

        assert!(!trigger.already_requested_for(None));
        assert!(!trigger.already_requested_for(Some(0)));
        assert!(!trigger.already_requested_for(Some(7)));
    }

    #[test]
    fn the_request_made_before_any_snapshot_completed_is_not_the_request_for_index_zero() {
        let trigger = SnapshotTrigger::Requested { completed: None };

        assert!(trigger.already_requested_for(None));
        assert!(!trigger.already_requested_for(Some(0)));
    }

    #[test]
    fn a_request_for_the_snapshot_at_index_zero_covers_only_that_snapshot() {
        let trigger = SnapshotTrigger::Requested { completed: Some(0) };

        assert!(trigger.already_requested_for(Some(0)));
        assert!(!trigger.already_requested_for(None));
        assert!(!trigger.already_requested_for(Some(1)));
    }
}

#[cfg(test)]
mod model;

#[cfg(test)]
mod pass_tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
