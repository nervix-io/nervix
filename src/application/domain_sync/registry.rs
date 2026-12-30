//! The syncs this server runs: who calls one off, and how far each of its partitions is.
//!
//! Layer: control plane.
//! - **Owns.** The list of running syncs, whether one can still be called off, and what each of its
//!   partitions has reached or waits for.
//! - **Depends on.** The partitions the coverage names and the readings their servers announce.
//! - **Must not know.** How a server is asked, when a sync ends, or how an answer reads.
//!
//! The run of a sync is the one writer of its progress. Statements that show or cancel a sync read
//! it here, and so do the progress reports of sessions and the node's metrics. Nothing here is
//! stored: a sync ends with the server that runs it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::domain_sync::UnitSyncStatus;
use nervix_models::{
    ClusterNodeName, CommandExecutionReference, DomainName, NodeRef, OwnershipStateComponent,
    PartitionSync, PartitionSyncOutcome, SyncEnding, SyncFailure, SyncLevel, SyncReport, SyncWait,
    SyncedPartition, Timestamp, WaitLimit, WaitingOperation, WaitingOperationKind,
};
use nervix_primitives::sync::{Arc, watch};

use super::coverage::CoveredPartition;

/// The waiting operations a server runs itself, by the id that calls each off. No committed record
/// shows them.
pub(in crate::application) type RunningOperations =
    BTreeMap<CommandExecutionReference, WaitingOperation>;

/// Every `SYNC` this server runs, which it does as the leader of the cluster.
pub(in crate::application) struct DomainSyncs {
    running: watch::Sender<BTreeMap<CommandExecutionReference, Arc<RunningSync>>>,
    /// The same syncs as the waiting operations they are, for whoever shows those and needs to know
    /// no more of a sync. It changes with `running`, inside the same change.
    operations: watch::Sender<RunningOperations>,
}

impl Default for DomainSyncs {
    fn default() -> Self {
        Self {
            running: watch::Sender::new(BTreeMap::new()),
            operations: watch::Sender::new(RunningOperations::new()),
        }
    }
}

impl DomainSyncs {
    /// The syncs that run now, as waiting operations, and every change of them.
    pub(in crate::application) fn subscribe(&self) -> watch::Receiver<RunningOperations> {
        self.operations.subscribe()
    }

    /// The syncs that run now, as waiting operations.
    pub(in crate::application) fn operations(&self) -> RunningOperations {
        self.operations.borrow().clone()
    }

    /// The sync that runs under `id`.
    pub(in crate::application) fn find(
        &self,
        id: &CommandExecutionReference,
    ) -> Option<Arc<RunningSync>> {
        self.running.borrow().get(id).cloned()
    }

    /// Every sync that runs now, in the order of their ids.
    pub(in crate::application) fn list(&self) -> Vec<Arc<RunningSync>> {
        self.running.borrow().values().cloned().collect()
    }

    /// Lists `sync` for as long as the returned registration lives.
    ///
    /// A client that lost its connection may send the same command again while this server still ends
    /// the first run of it. The new run takes the place of the first one, which is called off.
    pub(super) fn register(&self, sync: RunningSync) -> RegisteredSync<'_> {
        let sync = Arc::new(sync);
        let mut replaced = None;
        self.change(|running| replaced = running.insert(sync.id.clone(), sync.clone()));
        if let Some(replaced) = replaced {
            replaced.cancel();
        }
        RegisteredSync { syncs: self, sync }
    }

    fn change(
        &self,
        change: impl FnOnce(&mut BTreeMap<CommandExecutionReference, Arc<RunningSync>>),
    ) {
        self.running.send_modify(|running| {
            change(running);
            let mut operations = RunningOperations::new();
            for (id, sync) in running.iter() {
                operations.insert(id.clone(), sync.operation());
            }
            self.operations.send_replace(operations);
        });
    }
}

/// A sync that is listed as running. Dropping it takes the sync off the list.
pub(super) struct RegisteredSync<'a> {
    syncs: &'a DomainSyncs,
    sync: Arc<RunningSync>,
}

impl std::ops::Deref for RegisteredSync<'_> {
    type Target = RunningSync;

    fn deref(&self) -> &Self::Target {
        &self.sync
    }
}

impl Drop for RegisteredSync<'_> {
    fn drop(&mut self) {
        let sync = &self.sync;
        self.syncs.change(|running| {
            // A repeated command may have taken the id over meanwhile.
            if let Some(listed) = running.get(&sync.id)
                && Arc::ptr_eq(listed, sync)
            {
                running.remove(&sync.id);
            }
        });
    }
}

/// Whether a sync can still be called off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SyncStage {
    Running,
    /// Somebody called the sync off, and its run has not ended yet.
    CalledOff,
    /// The sync ended by itself.
    Ended,
}

/// One `SYNC` this server runs.
pub(in crate::application) struct RunningSync {
    /// The execution reference of the statement, which `CANCEL` names.
    pub(in crate::application) id: CommandExecutionReference,
    pub(in crate::application) domain: DomainName,
    pub(in crate::application) level: SyncLevel,
    /// When the statement was admitted.
    pub(in crate::application) since: Timestamp,
    /// The time after which the statement calls itself off, if it names one.
    pub(in crate::application) cancel_after: Option<Duration>,
    stage: watch::Sender<SyncStage>,
    progress: watch::Sender<SyncProgress>,
}

impl RunningSync {
    pub(super) fn new(
        id: CommandExecutionReference,
        domain: DomainName,
        level: SyncLevel,
        since: Timestamp,
        cancel_after: Option<Duration>,
    ) -> Self {
        Self {
            id,
            domain,
            level,
            since,
            cancel_after,
            stage: watch::Sender::new(SyncStage::Running),
            progress: watch::Sender::new(SyncProgress::default()),
        }
    }

    /// The clause that calls the statement off once its time passed, if it has one.
    pub(in crate::application) fn limit(&self) -> Option<WaitLimit> {
        let after = self.cancel_after?;
        Some(WaitLimit::Cancel { after })
    }

    /// The sync as the waiting operation it is.
    pub(in crate::application) fn operation(&self) -> WaitingOperation {
        WaitingOperation {
            id: Some(self.id.clone()),
            kind: WaitingOperationKind::Sync,
            domain: self.domain.clone(),
            since: self.since,
            limit: self.limit(),
        }
    }

    /// Calls the sync off. Answers whether it still ran: a sync that ended or that somebody else
    /// called off is not called off again.
    pub(in crate::application) fn cancel(&self) -> bool {
        self.leave_running(SyncStage::CalledOff)
    }

    /// Ends the sync. Answers whether nobody called it off first, which no ending overrules: whoever
    /// did was told that it is called off.
    pub(super) fn end(&self) -> bool {
        self.leave_running(SyncStage::Ended)
    }

    fn leave_running(&self, next: SyncStage) -> bool {
        self.stage.send_if_modified(|stage| match *stage {
            SyncStage::Running => {
                *stage = next;
                true
            }
            SyncStage::CalledOff | SyncStage::Ended => false,
        })
    }

    /// Resolves once somebody called the sync off.
    pub(super) async fn called_off(&self) {
        let mut stage = self.stage.subscribe();
        stage
            .wait_for(|stage| *stage == SyncStage::CalledOff)
            .await
            .assured("the sync that is waited for owns the sender of its stage");
    }

    /// The partitions of the sync and every change of how many of them still wait.
    pub(super) fn subscribe(&self) -> watch::Receiver<SyncProgress> {
        self.progress.subscribe()
    }

    /// Records where `partition` is.
    pub(super) fn record(&self, partition: &CoveredPartition, progress: PartitionProgress) {
        self.progress
            .send_if_modified(|sync| sync.record(partition, progress));
    }

    /// Records what the server of `partition` announced about it.
    pub(super) fn record_reading(&self, partition: &CoveredPartition, reading: UnitSyncStatus) {
        self.progress
            .send_if_modified(|sync| sync.read(partition, reading));
    }

    /// Forgets every partition `is_covered` does not name any more.
    pub(super) fn keep_covered(&self, is_covered: impl Fn(&CoveredPartition) -> bool) {
        self.progress
            .send_if_modified(|sync| sync.keep_covered(is_covered));
    }

    /// What the partitions that have not reached the level wait for, and how many partitions of a
    /// graph node wait for the same thing on one server.
    pub(in crate::application) fn waits(&self) -> BTreeMap<EntityWait, u64> {
        let progress = self.progress.borrow();
        let mut waits = BTreeMap::new();
        for (partition, progress) in &progress.partitions {
            let PartitionStanding::Waiting(waiting_for) = &progress.standing else {
                continue;
            };
            let wait = EntityWait {
                entity: partition.unit().node.clone(),
                owner: progress.owner.clone(),
                waiting_for: waiting_for.clone(),
            };
            let partitions: &mut u64 = waits.entry(wait).or_default();
            *partitions = partitions
                .checked_add(1)
                .assured("the partitions counted here are all held in memory");
        }
        waits
    }

    /// How the sync ended, with every partition and with what no save covers.
    pub(super) fn report(
        &self,
        ending: SyncEnding,
        unsaved: BTreeMap<NodeRef, BTreeSet<OwnershipStateComponent>>,
    ) -> SyncReport {
        let progress = self.progress.borrow();
        let mut partitions = BTreeMap::new();
        for (partition, progress) in &progress.partitions {
            let partition = SyncedPartition {
                unit: partition.unit().clone(),
                owner: progress.owner.clone(),
            };
            partitions.insert(partition, progress.outcome());
        }
        SyncReport {
            domain: self.domain.clone(),
            level: self.level,
            ending,
            partitions,
            unsaved,
        }
    }
}

/// What some partitions of one graph node wait for on one server.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::application) struct EntityWait {
    pub(in crate::application) entity: NodeRef,
    /// The server that runs the partitions, or that ran them last.
    pub(in crate::application) owner: Option<ClusterNodeName>,
    pub(in crate::application) waiting_for: SyncWait,
}

/// How far one partition is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PartitionStanding {
    Waiting(SyncWait),
    Reached,
    Failed(SyncFailure),
}

/// One partition of a running sync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PartitionProgress {
    /// The server that runs the partition, or that ran it last.
    pub(super) owner: Option<ClusterNodeName>,
    /// How many replicas confirm the partition's whole state at the level.
    pub(super) confirmed: u32,
    /// How many replicas have to.
    pub(super) asked: u32,
    pub(super) standing: PartitionStanding,
}

impl PartitionProgress {
    /// The outcome the partition has if the sync ends now.
    fn outcome(&self) -> PartitionSync {
        let outcome = match &self.standing {
            PartitionStanding::Reached => PartitionSyncOutcome::Reached,
            PartitionStanding::Waiting(waiting_for) => PartitionSyncOutcome::Cancelled {
                waiting_for: waiting_for.clone(),
            },
            PartitionStanding::Failed(reason) => PartitionSyncOutcome::Failed { reason: *reason },
        };
        PartitionSync {
            confirmed: self.confirmed,
            asked: self.asked,
            outcome,
        }
    }
}

/// How far the partitions of a running sync are.
#[derive(Debug, Default)]
pub(super) struct SyncProgress {
    partitions: BTreeMap<CoveredPartition, PartitionProgress>,
    /// How many partitions wait.
    waiting: usize,
    /// How many partitions failed.
    failed: usize,
    /// How often a partition began to wait: a new one, or one that had reached the level. While this
    /// stays the same, every partition that had reached the level has it still.
    lapses: u64,
}

/// What the run of a sync waits for in its progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SyncStanding {
    /// Some partitions wait, and none failed.
    Waiting,
    /// Every partition reached the level, and has it for as long as `lapses` stays the same.
    Reached { lapses: u64 },
    /// A partition can no longer reach the level.
    Failed,
}

impl SyncProgress {
    pub(super) fn standing(&self) -> SyncStanding {
        if self.failed > 0 {
            return SyncStanding::Failed;
        }
        if self.waiting > 0 {
            return SyncStanding::Waiting;
        }
        SyncStanding::Reached {
            lapses: self.lapses,
        }
    }

    /// Replaces what is known about `partition`, and answers whether anybody waits for the change:
    /// what a partition waits for is read by whoever shows the sync, but wakes no one.
    fn record(&mut self, partition: &CoveredPartition, next: PartitionProgress) -> bool {
        let before = self.partitions.get(partition);
        let waited = match before {
            Some(before) => matches!(before.standing, PartitionStanding::Waiting(_)),
            None => false,
        };
        let had_failed = match before {
            Some(before) => matches!(before.standing, PartitionStanding::Failed(_)),
            None => false,
        };
        let waits = matches!(next.standing, PartitionStanding::Waiting(_));
        let fails = matches!(next.standing, PartitionStanding::Failed(_));
        self.partitions.insert(partition.clone(), next);
        if waits && !waited {
            self.lapses = self
                .lapses
                .checked_add(1)
                .assured("a statement's partitions begin to wait fewer than 2^64 times");
        }
        self.recount(waited, waits, had_failed, fails)
    }

    fn recount(&mut self, waited: bool, waits: bool, had_failed: bool, fails: bool) -> bool {
        self.waiting = Self::counted(self.waiting, waited, waits);
        self.failed = Self::counted(self.failed, had_failed, fails);
        waited != waits || had_failed != fails
    }

    /// `count` once one of the partitions it counts left it, if `before`, and entered it, if `now`.
    fn counted(count: usize, before: bool, now: bool) -> usize {
        match (before, now) {
            (true, false) => count
                .checked_sub(1)
                .assured("a partition leaves a count only after it entered it"),
            (false, true) => count
                .checked_add(1)
                .assured("the partitions counted here are all held in memory"),
            (true, true) | (false, false) => count,
        }
    }

    fn read(&mut self, partition: &CoveredPartition, reading: UnitSyncStatus) -> bool {
        // A partition whose server announces something was recorded when the server was asked.
        let Some(current) = self.partitions.get(partition) else {
            return false;
        };
        let (confirmed, standing) = match reading {
            UnitSyncStatus::Waiting {
                confirmed,
                waiting_for,
            } => (confirmed, PartitionStanding::Waiting(waiting_for)),
            UnitSyncStatus::Reached { confirmed } => (confirmed, PartitionStanding::Reached),
            UnitSyncStatus::SaveFailed => (0, PartitionStanding::Failed(SyncFailure::SaveFailed)),
        };
        let next = PartitionProgress {
            owner: current.owner.clone(),
            confirmed,
            asked: current.asked,
            standing,
        };
        self.record(partition, next)
    }

    fn keep_covered(&mut self, is_covered: impl Fn(&CoveredPartition) -> bool) -> bool {
        let mut gone = Vec::new();
        for partition in self.partitions.keys() {
            if !is_covered(partition) {
                gone.push(partition.clone());
            }
        }
        let mut changed = false;
        for partition in gone {
            let progress = self
                .partitions
                .remove(&partition)
                .assured("the partition was listed from this very map");
            let waited = matches!(progress.standing, PartitionStanding::Waiting(_));
            let had_failed = matches!(progress.standing, PartitionStanding::Failed(_));
            changed |= self.recount(waited, false, had_failed, false);
        }
        changed
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "registry_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
mod tests {
    use nervix_models::{ModelKind, ModelName, NodeUnitRef, SyncReplicas, SyncTarget, Unit};

    use super::*;

    fn id(value: &str) -> CommandExecutionReference {
        CommandExecutionReference::parse(value).assured("the test reference is a valid literal")
    }

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).assured("the test node name is a valid literal")
    }

    fn partition(number: u32) -> CoveredPartition {
        let relay = ModelName::parse("payments").assured("the test name is a valid literal");
        let entity = NodeRef::new(ModelKind::Relay, relay);
        CoveredPartition::Unit(NodeUnitRef::new(entity, Unit::partition(number)))
    }

    fn sync(reference: &str) -> RunningSync {
        RunningSync::new(
            id(reference),
            DomainName::parse("shop").assured("the test domain is a valid literal"),
            SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::All)),
            Timestamp::from_unix_nanos(1_000_000_000),
            Some(Duration::from_secs(30)),
        )
    }

    fn waiting(waiting_for: SyncWait) -> PartitionProgress {
        PartitionProgress {
            owner: Some(node("node-1")),
            confirmed: 0,
            asked: 1,
            standing: PartitionStanding::Waiting(waiting_for),
        }
    }

    #[test]
    fn a_sync_is_listed_as_a_waiting_operation_for_as_long_as_it_is_registered() {
        let syncs = DomainSyncs::default();
        let mut operations = syncs.subscribe();
        operations.mark_unchanged();
        let registered = syncs.register(sync("first"));
        assert!(
            operations
                .has_changed()
                .assured("the registry keeps its sender")
        );
        let listed = operations.borrow_and_update().clone();
        let operation = listed
            .get(&id("first"))
            .assured("the registered sync is listed under its id");
        assert_eq!(operation.kind, WaitingOperationKind::Sync);
        assert_eq!(
            operation.limit,
            Some(WaitLimit::Cancel {
                after: Duration::from_secs(30)
            })
        );
        assert!(syncs.find(&id("first")).is_some());
        drop(registered);
        assert!(syncs.find(&id("first")).is_none());
        assert!(operations.borrow_and_update().is_empty());
        assert!(syncs.list().is_empty());
    }

    #[test]
    fn a_repeated_command_calls_its_first_run_off_and_stays_listed_after_it() {
        let syncs = DomainSyncs::default();
        let first = syncs.register(sync("again"));
        let second = syncs.register(sync("again"));
        assert!(!first.end(), "the first run was called off");
        drop(first);
        let listed = syncs
            .find(&id("again"))
            .assured("the end of the first run leaves the second one listed");
        assert!(Arc::ptr_eq(&listed, &second.sync));
        assert!(second.end());
    }

    #[test]
    fn whichever_of_a_cancellation_and_the_end_comes_first_decides() {
        let cancelled = sync("cancelled");
        assert!(cancelled.cancel());
        assert!(!cancelled.cancel(), "a sync is called off once");
        assert!(
            !cancelled.end(),
            "the end does not overrule the cancellation"
        );

        let ended = sync("ended");
        assert!(ended.end());
        assert!(!ended.cancel(), "an ended sync cannot be called off");
    }

    #[test]
    fn partitions_that_wait_for_the_same_thing_on_one_server_are_counted_together() {
        let sync = sync("waits");
        let servers = SyncWait::Servers { assigned: 0 };
        sync.record(&partition(0), waiting(servers.clone()));
        sync.record(&partition(1), waiting(servers.clone()));
        sync.record(&partition(2), waiting(SyncWait::Owner));
        sync.record_reading(&partition(2), UnitSyncStatus::Reached { confirmed: 1 });
        let relay = ModelName::parse("payments").assured("the test name is a valid literal");
        let expected = EntityWait {
            entity: NodeRef::new(ModelKind::Relay, relay),
            owner: Some(node("node-1")),
            waiting_for: servers,
        };
        assert_eq!(sync.waits(), BTreeMap::from([(expected, 2)]));
    }

    #[test]
    fn the_run_is_woken_only_when_a_partition_begins_or_stops_to_wait() {
        let sync = sync("wakes");
        sync.record(&partition(0), waiting(SyncWait::Owner));
        let mut progress = sync.subscribe();
        progress.mark_unchanged();
        let changed = |progress: &mut watch::Receiver<SyncProgress>| {
            let changed = progress.has_changed().assured("the sync keeps its sender");
            progress.mark_unchanged();
            changed
        };
        // Another reason to wait is shown to whoever reads it, and wakes nobody.
        let servers = SyncWait::Servers { assigned: 0 };
        let reading = UnitSyncStatus::Waiting {
            confirmed: 0,
            waiting_for: servers.clone(),
        };
        sync.record_reading(&partition(0), reading);
        assert!(!changed(&mut progress));
        assert_eq!(sync.waits().len(), 1);
        assert_eq!(progress.borrow().standing(), SyncStanding::Waiting);

        sync.record_reading(&partition(0), UnitSyncStatus::Reached { confirmed: 1 });
        assert!(changed(&mut progress));
        let SyncStanding::Reached { lapses } = progress.borrow().standing() else {
            panic!("the only partition reached the level");
        };

        // The partition falls back and reaches the level again before the run looks.
        let reading = UnitSyncStatus::Waiting {
            confirmed: 0,
            waiting_for: servers,
        };
        sync.record_reading(&partition(0), reading);
        sync.record_reading(&partition(0), UnitSyncStatus::Reached { confirmed: 1 });
        assert!(changed(&mut progress));
        let SyncStanding::Reached { lapses: later } = progress.borrow().standing() else {
            panic!("the only partition reached the level again");
        };
        assert_ne!(lapses, later, "the run can tell that the partition lapsed");
    }

    #[test]
    fn a_partition_that_is_no_longer_covered_is_neither_waited_for_nor_reported() {
        let sync = sync("dropped");
        sync.record(&partition(0), waiting(SyncWait::NoOwner));
        sync.record(&partition(1), waiting(SyncWait::Owner));
        sync.record_reading(&partition(1), UnitSyncStatus::Reached { confirmed: 1 });
        sync.keep_covered(|covered| *covered == partition(1));
        let standing = sync.subscribe().borrow().standing();
        assert!(matches!(standing, SyncStanding::Reached { .. }));
        let report = sync.report(SyncEnding::Reached, BTreeMap::new());
        assert_eq!(report.partitions.len(), 1);
        assert_eq!(report.counts().reached, 1);
    }

    #[test]
    fn a_failed_partition_decides_and_the_others_are_reported_as_cancelled() {
        let sync = sync("failed");
        sync.record(&partition(0), waiting(SyncWait::Owner));
        sync.record(&partition(1), waiting(SyncWait::Owner));
        sync.record_reading(&partition(1), UnitSyncStatus::SaveFailed);
        assert_eq!(
            sync.subscribe().borrow().standing(),
            SyncStanding::Failed,
            "one failed partition ends the sync, whatever the others wait for"
        );
        let counts = sync.report(SyncEnding::Failed, BTreeMap::new()).counts();
        assert_eq!((counts.reached, counts.cancelled, counts.failed), (0, 1, 1));
    }
}
