//! Layer: data plane.
//! Owns: persistence and replica polling tasks for runtime state.
//! May depend on: runtime state carriers, the state store, interconnect, and vocabulary models.
//! Must not know: control-plane transactions, Plexus parsing, or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "replica task and placement installation establish ownership-bound execution \
                  lifetimes"
    )
)]

use std::future::Future;

use nervix_checkpoint_replication::{SaveDue, SaveShare};
use nervix_primitives::sync::DropGuard;

use super::{
    unit_lineages::{UnitHistory, UnitRun},
    *,
};

/// Inference writers retain their recorder; other writers carry a zero-sized reporter.
pub(in crate::runtime) trait SnapshotFailureReporter:
    Send + Sync + 'static
{
    const REPORTS_FAILURES: bool;
    fn failed(&self, runtime: &Runtime) -> bool;
}

impl SnapshotFailureReporter for () {
    const REPORTS_FAILURES: bool = false;
    fn failed(&self, _runtime: &Runtime) -> bool {
        true
    }
}

impl SnapshotFailureReporter for crate::metrics::InferencerStateMetrics {
    const REPORTS_FAILURES: bool = true;
    fn failed(&self, runtime: &Runtime) -> bool {
        self.snapshot_failed(Instant::now(), runtime.state_snapshot_interval())
    }
}

/// A branch-keyed entity as the task that keeps this node's copy of it follows the entity's owner.
pub(in crate::runtime) struct FollowedEntity {
    /// The owner's branch lifecycle, which names the entity's branches.
    pub(in crate::runtime) branch_lru: RuntimeStatePlacement,
    /// What this node holds of that lifecycle, and what the owner offered.
    pub(in crate::runtime) lifecycle: Arc<ReplicatedBranchLifecycle>,
    /// The state the entity keeps for each of its branches, when it keeps one.
    pub(in crate::runtime) branch_states: Option<RuntimeStateKind>,
    /// Where a sync that follows this node's copy learns what a round left here.
    pub(in crate::runtime) copies: UnitCopies,
}

/// What this node found as it published the identities of one schedule.
#[derive(Default)]
struct PublishedIdentities {
    /// Every unit of the schedule, also one that keeps the identity it had.
    units: HashSet<DomainNodeUnitRef>,
    /// The replicas the schedule names anew for units this node goes on owning.
    named: NamedReplicas,
}

/// Why a materialized relay's checkpoint writer saves the relay's records.
enum RelaySaveCause {
    /// The snapshot interval has passed.
    Interval,
    /// A sync asked for what the relay holds now, on this node and on the relay's replicas.
    Sync(SaveDue),
    /// The relay's unit waits to see a revision persisted, or offered to the relay's replicas.
    Request,
}

/// How the save a sync asked a branch's writer for ended.
enum AskedBranchSave {
    /// This node's disk holds everything the branch changed before the sync asked.
    Saved,
    /// The branch could not publish, or its state could not be written.
    Failed,
    /// The branch ends, so its last write answers the sync instead.
    BranchEnds,
}

/// When a checkpoint writer saves next: one snapshot interval after its previous save, or after it
/// started. A changed interval starts a fresh period, and unrelated policy changes never postpone a
/// save.
struct SnapshotCadence {
    interval: Duration,
    due: Instant,
}

impl SnapshotCadence {
    fn new(interval: Duration, now: Instant) -> Self {
        Self {
            interval,
            due: now + interval,
        }
    }

    /// Follow the snapshot interval the cluster parameters hold now.
    fn follow(&mut self, interval: Duration, now: Instant) {
        if interval != self.interval {
            self.interval = interval;
            self.due = now + interval;
        }
    }

    /// When the next save is due.
    fn due(&self) -> Instant {
        self.due
    }

    /// Record a save at `now`, which starts the next period.
    fn saved(&mut self, now: Instant) {
        self.due = now + self.interval;
    }
}

/// The tasks that write this node's checkpoints of runtime state: the snapshot task of each
/// deduplicator, window, inferencer and WASM processor branch, and the [`CheckpointWriter`] of the
/// state each scheduled node's placement keeps on this node.
///
/// Each task outlives the tasks that change its state. A branch's snapshot task still writes what
/// the branch published last once its branch task is gone, whether that task stopped or an
/// enforced stop ended it, and a placement's checkpoint writer makes its last write only once every
/// task that changes the placement's state has ended. No such task can therefore own one to its
/// end, so the runtime does, and none outlives the runtime with the node's storage open. Closing
/// the owner tells every task to write its state now and end; waiting for it returns once each of
/// them has finished.
///
/// Each task is also counted for its domain. A domain's stop ends every task of the domain's
/// execution, which leaves each branch's snapshot task making its last write, then tells each
/// placement's checkpoint writer to make its own, and waits for the domain's tasks before it
/// returns, so a stopped domain's checkpoints are on disk when its stop completes.
pub(in crate::runtime) struct StateSnapshotTasks {
    tracker: TaskTracker,
    stopping: CancellationToken,
    /// The snapshot tasks of every domain that has one. Each tracker is closed as it is created,
    /// so waiting for it returns as soon as it counts no task.
    domains: DashMap<DomainName, TaskTracker, RandomState>,
    /// The domains an enforced stop tears down: each branch snapshot task of one of them ends
    /// without its last write, so the domain keeps the last snapshot it took before the stop.
    abandoned_last_writes:
        nervix_primitives::publication::ArcSwap<std::collections::BTreeSet<DomainName>>,
}

/// A tracker that counts its domain's snapshot tasks, closed so that waiting for it ends when no
/// task is left rather than when an owner closes it.
fn closed_domain_tracker() -> TaskTracker {
    let tracker = TaskTracker::new();
    tracker.close();
    tracker
}

impl StateSnapshotTasks {
    /// The signal a snapshot task waits for beside its own branch's stop.
    pub(in crate::runtime) fn stopping(&self) -> CancellationToken {
        self.stopping.clone()
    }

    /// Start `task`, the snapshot task of a branch or a placement of `domain`.
    pub(in crate::runtime) fn spawn(
        &self,
        domain: &DomainName,
        task: impl Future<Output = ()> + Send + 'static,
    ) -> JoinHandle<()> {
        // The task counts for its domain while the domain's entry is held, so a stop that finds the
        // domain's tracker empty and removes it never removes a tracker this task joins.
        let domain_tasks = self
            .domains
            .entry(domain.clone())
            .or_insert_with(closed_domain_tracker);
        let task = domain_tasks.track_future(task);
        drop(domain_tasks);
        nervix_primitives::task::spawn(self.tracker.track_future(task))
    }

    /// Start `writer`, the checkpoint writer of the `state` a placement of `domain` keeps, with the
    /// signal that tells it to make its last write and its share in `saves`, which tells it that a
    /// sync wants a save now. The returned handle sends the last write's signal when the domain's
    /// stop tells it to, or when the placement drops it.
    pub(in crate::runtime) fn spawn_checkpoint_writer<F>(
        &self,
        domain: &DomainName,
        state: RuntimeStateKind,
        saves: UnitSaves,
        writer: impl FnOnce(LastWriteSignal, SaveShare) -> F,
    ) -> CheckpointWriter
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let placement_stopped = CancellationToken::new();
        let signal = LastWriteSignal {
            placement_stopped: placement_stopped.clone(),
            runtime_stopping: self.stopping(),
        };
        // The writer takes part from here on, so a sync that finds the handle finds the writer.
        let task = self.spawn(domain, writer(signal, saves.join()));
        CheckpointWriter {
            state,
            saves,
            last_write: placement_stopped.drop_guard(),
            task,
        }
    }

    pub(in crate::runtime) fn close(&self) {
        self.stopping.cancel();
        self.tracker.close();
    }

    /// Has every branch snapshot task of `domain` end without its last write, as an enforced stop
    /// tears the domain down.
    pub(in crate::runtime) fn abandon_last_writes(&self, domain: &DomainName) {
        self.abandoned_last_writes.rcu(|current| {
            let mut next = current.as_ref().clone();
            next.insert(domain.clone());
            next
        });
    }

    /// Whether a branch snapshot task of `domain` ends without its last write.
    pub(in crate::runtime) fn abandons_last_write(&self, domain: &DomainName) -> bool {
        self.abandoned_last_writes.load().contains(domain)
    }

    /// Lets the snapshot tasks of `domain` make their last writes again, once its enforced stop's
    /// teardown is over.
    pub(in crate::runtime) fn keep_last_writes(&self, domain: &DomainName) {
        if !self.abandons_last_write(domain) {
            return;
        }
        self.abandoned_last_writes.rcu(|current| {
            let mut next = current.as_ref().clone();
            next.remove(domain);
            next
        });
    }

    pub(in crate::runtime) async fn wait(&self) {
        self.tracker.wait().await;
    }

    /// Wait until no snapshot task of `domain` is left. The caller has ended every task of the
    /// domain's execution and told each of its checkpoint writers to make its last write, so each
    /// task this waits for is making that write.
    pub(in crate::runtime) async fn wait_for_domain(&self, domain: &DomainName) {
        loop {
            let Some(domain_tasks) = self.domains.get(domain) else {
                return;
            };
            let tasks = domain_tasks.value().clone();
            // The shard is released before the wait, which lasts as long as the slowest write.
            drop(domain_tasks);
            tasks.wait().await;
            // A closed tracker can become briefly empty and wake this wait before another
            // snapshot task registers. Keep waiting when that task joined before removal.
            if self
                .domains
                .remove_if(domain, |_, tasks| tasks.is_empty())
                .is_some()
            {
                return;
            }
        }
    }
}

/// What tells a placement's checkpoint writer to make its last write: the placement's stop, sent
/// once every task that changes the placement's state has ended or when the placement is dropped,
/// or the stop of the runtime.
pub(in crate::runtime) struct LastWriteSignal {
    placement_stopped: CancellationToken,
    runtime_stopping: CancellationToken,
}

impl LastWriteSignal {
    /// Returns once either stop has arrived. Both tell the writer the same thing, so the order in
    /// which they are polled decides nothing, and a fixed order asks no scheduler, a model
    /// checker's included, for a random choice it would have to replay.
    pub(in crate::runtime) async fn arrived(&self) {
        nervix_primitives::select! {
            biased;
            _ = self.placement_stopped.cancelled() => {}
            _ = self.runtime_stopping.cancelled() => {}
        }
    }
}

/// The handle a placement keeps on the writer of its state's checkpoints, a task the runtime's
/// [`StateSnapshotTasks`] owns and counts for the placement's domain.
///
/// The writer writes the state on every snapshot interval, and once more when the handle tells it
/// to or is dropped: that is the write a domain's stop waits for. A reassignment that replaces the
/// placement's runtime ends the writer without it. Beside its interval the writer also writes when
/// a sync asks its [`UnitSaves`] for a save.
pub(in crate::runtime) struct CheckpointWriter {
    state: RuntimeStateKind,
    saves: UnitSaves,
    last_write: DropGuard,
    task: JoinHandle<()>,
}

impl CheckpointWriter {
    /// The state this writer saves.
    pub(in crate::runtime) fn state(&self) -> RuntimeStateKind {
        self.state
    }

    /// Where a sync asks this writer for a save.
    pub(in crate::runtime) fn saves(&self) -> &UnitSaves {
        &self.saves
    }

    /// Tells the writer to make its last write. The runtime owns the writer, so whoever needs that
    /// write waits for it through [`StateSnapshotTasks::wait_for_domain`].
    pub(in crate::runtime) fn write_last(self) {
        let Self {
            last_write, task, ..
        } = self;
        drop(last_write);
        drop(task);
    }

    /// Ends the writer without its last write. A save it still owes a sync ends as interrupted.
    pub(in crate::runtime) async fn abort(self) {
        let Self {
            last_write, task, ..
        } = self;
        task.abort();
        task.join_after_shutdown("placement checkpoint writer")
            .await;
        // The writer has ended, so the signal this guard would send reaches nobody.
        drop(last_write.disarm());
    }
}

impl Runtime {
    /// Start the checkpoint writer of a Kafka ingestor's domain offsets, which writes them on every
    /// snapshot interval and once more when its [`CheckpointWriter`] tells it to: once its domain's
    /// stop has ended every task that changes them.
    pub(in crate::runtime) fn spawn_kafka_offset_snapshot_task(
        &self,
        state: KafkaOffsetStatePersistence,
    ) -> Option<CheckpointWriter> {
        let store = self.inner.state_store.as_ref()?.clone();
        let mut cadence = SnapshotCadence::new(self.state_snapshot_interval(), Instant::now());
        let mut parameters = self.cluster_parameter_installs();
        let runtime = self.clone();
        let domain = state.read().placement().domain.clone();
        Some(self.inner.state_snapshot_tasks.spawn_checkpoint_writer(
            &domain,
            RuntimeStateKind::KafkaOffset,
            UnitSaves::default(),
            move |last_write, mut asked| async move {
                let save_and_offer = |runtime: &Runtime| -> error_stack::Result<(), RuntimePersistenceError> {
                    if !state.is_dirty() {
                        return Ok(());
                    }
                    let offsets = state.read();
                    let snapshot = offsets.latest_snapshot()?;
                    if snapshot.revision() <= state.last_persisted_revision() {
                        return Ok(());
                    }
                    store.persist_captured_snapshot(offsets.placement(), &snapshot)?;
                    state.record_persisted(snapshot.revision());
                    runtime.announce_checkpoint(
                        offsets.placement(), offsets.replication(), snapshot.lsm,
                    );
                    Ok(())
                };
                loop {
                    nervix_primitives::task::consume_budget().await;
                    parameters.borrow_and_update();
                    cadence.follow(runtime.state_snapshot_interval(), Instant::now());
                    nervix_primitives::select! {
                        _ = last_write.arrived() => break,
                        _ = parameters.changed() => {}
                        () = nervix_primitives::declare_timer!(cadence, "the Kafka offset checkpoint writer saves the offsets once every state snapshot interval", sleep_until(cadence.due())) => {
                            cadence.saved(Instant::now());
                            if let Err(error) = save_and_offer(&runtime) {
                                warn!(error = format!("{error:#}"), "failed to persist kafka offset snapshot");
                            }
                        }
                        due = asked.asked() => match save_and_offer(&runtime) {
                            Ok(()) => asked.saved(due),
                            Err(error) => {
                                warn!(error = format!("{error:#}"), "failed to persist kafka offset snapshot for a sync");
                                asked.failed(due);
                            }
                        },
                    }
                }
                let placement = state.read().placement().clone();
                runtime.wait_for_slow_last_write(&placement).await;
                let _initializers = state.read().start_coordination().capture_guard().await;
                match save_and_offer(&runtime) {
                    Ok(()) => asked.leave_saved(),
                    Err(error) => warn!(
                        error = format!("{error:#}"),
                        "failed to flush kafka offset snapshot during shutdown"
                    ),
                }
            },
        ))
    }

    /// Spawn the task that keeps one branch state current for its replicas and on disk.
    ///
    /// The task wakes when the branch's state first changes after an offer and at every offer. It
    /// has a changed state offered at most once every publication interval, so replicas follow the
    /// branch without anything reading its live state: it asks the branch task to publish through
    /// `snapshot_requests`, or offers the newest generation of a task that publishes after every
    /// step by itself. A generation offered and not saved yet is saved once per snapshot interval,
    /// and a window's first running copy after a final one at once. A clean branch whose
    /// publication is saved holds no timer. When the branch stops, the task saves what was
    /// published last, including when the branch task is gone and can no longer publish.
    ///
    /// When a sync asks `saves` for a save, the task has the branch publish what it changed and
    /// saves that at once, whatever its interval. A branch that ends meanwhile answers with its last
    /// write.
    ///
    /// The task runs under the runtime's [`StateSnapshotTasks`], not under its branch task, so a
    /// runtime that stops waits for that last write. The handle this returns only lets a branch
    /// that stops in time wait for it too; dropping it leaves the task with the runtime.
    pub(in crate::runtime) fn spawn_published_branch_state_snapshot_task<
        R: SnapshotFailureReporter,
    >(
        &self,
        shutdown_tx: &watch::Sender<bool>,
        state: PublishedBranchState,
        snapshot_requests: mpsc::Sender<ProcessorSnapshotRequest>,
        reporter: R,
        saves: &UnitSaves,
    ) -> Option<JoinHandle<()>> {
        let store = self.inner.state_store.as_ref()?.clone();
        self.start_changed_branch_offers(state.placement());
        let mut cadence = SnapshotCadence::new(self.state_snapshot_interval(), Instant::now());
        let runtime = self.clone();
        let mut shutdown_rx = shutdown_tx.subscribe();
        let mut parameters = self.cluster_parameter_installs();
        let runtime_stopping = self.inner.state_snapshot_tasks.stopping();
        let domain = state.placement().domain.clone();
        let task_domain = domain.clone();
        // The task takes part before its branch takes any input, so a sync that finds the branch
        // finds its writer.
        let mut asked = saves.join();
        let saves = saves.clone();
        Some(self.inner.state_snapshot_tasks.spawn(&domain, async move {
            // A branch that takes no more requests is ending.
            let is_ending = || snapshot_requests.is_closed();
            // The earliest moment the task asks for the next publication.
            let mut publication_spacing: Option<Instant> = None;
            // A publication whose prompt save failed waits for the snapshot interval instead.
            let mut prompt_save_failed: Option<u64> = None;
            loop {
                nervix_primitives::task::consume_budget().await;
                let changed = state.changed().notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                parameters.borrow_and_update();
                let now = Instant::now();
                cadence.follow(runtime.state_snapshot_interval(), now);
                let unsaved = state.holds_unsaved_publication();
                let published = state.published_revision();
                if unsaved && state.persists_promptly() && prompt_save_failed != Some(published) {
                    let executor = &runtime.inner.executor;
                    if !runtime.persist_branch_state(&state, &store, executor, &reporter).await {
                        prompt_save_failed = Some(published);
                    }
                    continue;
                }
                let publish_at = if state.is_live_dirty() {
                    Some(publication_spacing.unwrap_or(now))
                } else {
                    None
                };
                let save_at = if unsaved { Some(cadence.due()) } else { None };
                nervix_primitives::select! {
                    changed = shutdown_rx.changed() => {
                        // A branch task that ends between two of its events says so. One that is
                        // cut off drops the signal without a word.
                        let ended_between_events = *shutdown_rx.borrow();
                        if changed.is_err() || ended_between_events {
                            if runtime.inner.state_snapshot_tasks.abandons_last_write(&task_domain) {
                                break;
                            }
                            let publication = state.request_publication(&snapshot_requests).await;
                            if let Err(error) = &publication
                                && (!R::REPORTS_FAILURES || reporter.failed(&runtime))
                            {
                                warn!(
                                    kind = state.placement().kind.as_str(),
                                    error = %format_args!("{error:#}"),
                                    "failed to publish branch state during shutdown"
                                );
                            }
                            let saved =
                                runtime.persist_stopped_branch_state(&state, &store, &reporter).await;
                            // Only a last write that holds everything the branch changed answers
                            // a sync. After any other the sync looks the unit up again. The rows of
                            // an event that was cut off can have left without what it changed.
                            if ended_between_events
                                && saved
                                && publication.is_ok()
                                && !state.is_live_dirty()
                            {
                                asked.leave_saved();
                            }
                            break;
                        }
                    }
                    _ = runtime_stopping.cancelled() => {
                        let _saved =
                            runtime.persist_stopped_branch_state(&state, &store, &reporter).await;
                        break;
                    }
                    () = &mut changed => {}
                    _ = parameters.changed() => {}
                    () = nervix_primitives::declare_timer!(
                        pacing,
                        "a changed branch publishes at most once every runtime-state-publication-interval",
                        sleep_until(publish_at.unwrap_or(now))
                    ), if publish_at.is_some() => {
                        publication_spacing = Some(Instant::now() + *runtime.inner.state_publication_interval.value());
                        if let Err(error) = state.request_publication(&snapshot_requests).await
                            && (!R::REPORTS_FAILURES || reporter.failed(&runtime))
                        {
                            warn!(
                                kind = state.placement().kind.as_str(),
                                error = %format_args!("{error:#}"),
                                "failed to publish branch state"
                            );
                        }
                    }
                    () = nervix_primitives::declare_timer!(
                        cadence,
                        "a branch saves its newest publication once every state snapshot interval",
                        sleep_until(save_at.unwrap_or(now))
                    ), if save_at.is_some() => {
                        cadence.saved(Instant::now());
                        let executor = &runtime.inner.executor;
                        let _saved =
                            runtime.persist_branch_state(&state, &store, executor, &reporter).await;
                    }
                    due = asked.asked(), if !is_ending() => {
                        let executor = saves.executor(&runtime.inner.executor);
                        let ended = runtime
                            .save_branch_for_sync(
                                &state,
                                &snapshot_requests,
                                &store,
                                &executor,
                                &reporter,
                            )
                            .await;
                        match ended {
                            AskedBranchSave::Saved => asked.saved(due),
                            AskedBranchSave::Failed => asked.failed(due),
                            AskedBranchSave::BranchEnds => {}
                        }
                    }
                }
            }
        }))
    }

    /// Save, for a sync, everything the branch changed before this call.
    ///
    /// A branch that publishes every save by itself has the newest one saved before its task is
    /// asked for the step that runs now. That step can take long, and until it ends the branch has
    /// nothing else to save, so this wait holds none of its regular saves back.
    async fn save_branch_for_sync<R: SnapshotFailureReporter>(
        &self,
        state: &PublishedBranchState,
        snapshot_requests: &mpsc::Sender<ProcessorSnapshotRequest>,
        store: &RuntimeStateStore,
        executor: &nervix_execution::Executor,
        reporter: &R,
    ) -> AskedBranchSave {
        if state.offer_own_save()
            && !self
                .persist_branch_state(state, store, executor, reporter)
                .await
        {
            return AskedBranchSave::Failed;
        }
        if let Err(error) = state.request_complete_publication(snapshot_requests).await {
            if snapshot_requests.is_closed() {
                return AskedBranchSave::BranchEnds;
            }
            if !R::REPORTS_FAILURES || reporter.failed(self) {
                warn!(
                    kind = state.placement().kind.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to publish branch state for a sync"
                );
            }
            return AskedBranchSave::Failed;
        }
        if self
            .persist_branch_state(state, store, executor, reporter)
            .await
        {
            AskedBranchSave::Saved
        } else {
            AskedBranchSave::Failed
        }
    }

    /// Waits out the delay a scenario gave the last write of `placement`'s state as its domain
    /// stops, as storage slow to take a large checkpoint would.
    async fn wait_for_slow_last_write(&self, placement: &RuntimeStatePlacement) {
        if let Some(delay) = self.inner.fault_injection.stopped_state_write_delay(
            &placement.domain,
            placement.kind,
            &placement.identifier,
        ) {
            nervix_primitives::declare_timer!(
                pacing,
                "Delays state publication by the time supplied by the test",
                sleep(delay)
            )
            .await;
        }
    }

    /// Write what a branch published last through its codec, encoding it through `executor`, and
    /// return the revision once it is on this node's disk, or `None` when the disk holds it already.
    async fn write_published_branch_state(
        &self,
        state: &PublishedBranchState,
        store: &RuntimeStateStore,
        executor: &nervix_execution::Executor,
    ) -> RuntimeStateResult<Option<u64>> {
        self.inner
            .fault_injection
            .wait_for_held_branch_state_writes()
            .await;
        state
            .persist_published(store, executor, &self.inner.snapshot_staging)
            .await
    }

    /// Write what a branch that has stopped published last, and offer the checkpoint to its
    /// replicas. Answers whether that publication is saved.
    pub(super) async fn persist_stopped_branch_state<R: SnapshotFailureReporter>(
        &self,
        state: &PublishedBranchState,
        store: &RuntimeStateStore,
        reporter: &R,
    ) -> bool {
        self.wait_for_slow_last_write(state.placement()).await;
        let persisted = self
            .write_published_branch_state(state, store, &self.inner.executor)
            .await;
        match persisted {
            Ok(Some(lsm)) => {
                self.announce_checkpoint(state.placement(), state.replication(), lsm);
                true
            }
            Ok(None) => true,
            Err(error) => {
                if !R::REPORTS_FAILURES || reporter.failed(self) {
                    warn!(
                    kind = state.placement().kind.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to flush branch state snapshot during shutdown"
                    );
                }
                false
            }
        }
    }

    /// Write what a branch published last and has not saved yet, encoding it through `executor`,
    /// and offer the checkpoint to its replicas. Answers whether that publication is saved.
    async fn persist_branch_state<R: SnapshotFailureReporter>(
        &self,
        state: &PublishedBranchState,
        store: &RuntimeStateStore,
        executor: &nervix_execution::Executor,
        reporter: &R,
    ) -> bool {
        let persisted = self
            .write_published_branch_state(state, store, executor)
            .await;
        match persisted {
            Ok(Some(lsm)) => {
                self.announce_checkpoint(state.placement(), state.replication(), lsm);
                true
            }
            Ok(None) => true,
            Err(error) => {
                if !R::REPORTS_FAILURES || reporter.failed(self) {
                    warn!(
                        kind = state.placement().kind.as_str(),
                        error = %format_args!("{error:#}"),
                        "failed to persist branch state snapshot"
                    );
                }
                false
            }
        }
    }

    /// Start the checkpoint writer of a materialized relay's records on this node, its owner or one
    /// of its replicas, which writes them on every snapshot interval, at once when a sync asks for
    /// it or the relay's unit waits to see a revision saved, and once more when its
    /// [`CheckpointWriter`] tells it to: once its domain's stop has ended the relay's state task,
    /// which applies what the relay still delivers as it stops, and every other task that changes
    /// the records.
    ///
    /// A save for a sync is a regular one that comes early: it offers the replicas what it stored.
    ///
    /// The unit asks for a save to confirm that it forgot rows it gave away. A row's new unit has
    /// it on every replica of its own before it asks for that, so nothing waits for this unit's
    /// replicas to drop their copy. So this save only stores the records and tells the replicas
    /// nothing. The unit also asks for one when the former unit of a row it took over holds back
    /// further records of the row's key until it may forget its copy. That save offers the
    /// replicas what it stored, unless they would hear of a row given away with it.
    ///
    /// Whatever the unit asks for, the regular saves fall due as if it had not. The next of those,
    /// or the last write, offers the replicas what is stored by then. A save the unit waits for
    /// that fails is not repeated: the next regular one stores the records.
    pub(in crate::runtime) fn spawn_materialized_stream_snapshot_task(
        &self,
        state: MaterializedRelayStatePersistence,
    ) -> Option<CheckpointWriter> {
        let store = self.inner.state_store.as_ref()?.clone();
        let mut cadence = SnapshotCadence::new(self.state_snapshot_interval(), Instant::now());
        let mut parameters = self.cluster_parameter_installs();
        let runtime = self.clone();
        let executor = self.inner.executor.clone();
        let domain = state.read().placement().domain.clone();
        let saves = UnitSaves::default();
        let asked_executor = saves.executor(&executor);
        // The writer listens before the unit that asks for saves starts, so it misses none of them.
        let mut requested = state.requested_saves();
        Some(self.inner.state_snapshot_tasks.spawn_checkpoint_writer(
            &domain,
            RuntimeStateKind::MaterializedRelay,
            saves,
            move |last_write, mut asked| async move {
                let flush_latest_snapshot =
                    async |executor: &nervix_execution::Executor| {
                        if !state.is_dirty() {
                            return Ok(());
                        }
                        let checkpointed = state.read().placement();
                        runtime
                            .inner
                            .fault_injection
                            .pause_materialized_checkpoint_if_armed(
                                &checkpointed.domain,
                                &checkpointed.identifier,
                            )
                            .await;
                        let last_persisted = state.last_persisted_revision();
                        let rows = state.read().rows_lineage();
                        let sealed = state
                            .read()
                            .seal_held_after(
                                executor,
                                &runtime.inner.snapshot_staging,
                                Some(last_persisted),
                            )
                            .await;
                        let sealed = match sealed {
                            Ok(Some(sealed)) => sealed,
                            Ok(None) => return Ok(()),
                            Err(error) => {
                                return Err(
                                    error.change_context(RuntimePersistenceError::EncodeState)
                                );
                            }
                        };
                        let revision = nervix_models::CheckpointRevision::new(
                            sealed.descriptor.lineage,
                            sealed.descriptor.revision,
                        );
                        let materialized = state.read();
                        let placement = materialized.placement().clone();
                        store
                            .publish_checkpoint_artifact(&placement, revision, sealed.artifact)
                            .await?;
                        state.record_persisted(revision, rows);
                        Ok::<(), Report<RuntimePersistenceError>>(())
                    };
                loop {
                    nervix_primitives::task::consume_budget().await;
                    parameters.borrow_and_update();
                    cadence.follow(runtime.state_snapshot_interval(), Instant::now());
                    // A regular save that is due comes first and serves what was asked for as well,
                    // so however often a unit asks, its replicas hear of its records on time.
                    let cause = nervix_primitives::select! {
                        biased;
                        _ = last_write.arrived() => break,
                        _ = parameters.changed() => continue,
                        () = nervix_primitives::declare_timer!(cadence, "the materialized relay checkpoint writer saves the records once every state snapshot interval", sleep_until(cadence.due())) => {
                            RelaySaveCause::Interval
                        }
                        due = asked.asked() => RelaySaveCause::Sync(due),
                        () = requested.next() => RelaySaveCause::Request,
                    };
                    let executor = match &cause {
                        RelaySaveCause::Interval => {
                            cadence.saved(Instant::now());
                            &executor
                        }
                        RelaySaveCause::Sync(_) => &asked_executor,
                        RelaySaveCause::Request => &executor,
                    };
                    if let Err(error) = flush_latest_snapshot(executor).await {
                        warn!(
                            error = format!("{error:#}"),
                            "failed to persist materialized relay snapshot"
                        );
                        if let RelaySaveCause::Sync(due) = cause {
                            asked.failed(due);
                        }
                        continue;
                    }
                    match cause {
                        RelaySaveCause::Interval => runtime.offer_stored_relay(&state),
                        RelaySaveCause::Sync(due) => {
                            runtime.offer_stored_relay(&state);
                            asked.saved(due);
                        }
                        RelaySaveCause::Request => {
                            if state.offer_is_requested() {
                                runtime.offer_stored_relay(&state);
                            }
                        }
                    }
                }
                let placement = state.read().placement().clone();
                runtime.wait_for_slow_last_write(&placement).await;
                match flush_latest_snapshot(&executor).await {
                    Ok(()) => {
                        runtime.offer_stored_relay(&state);
                        asked.leave_saved();
                    }
                    Err(error) => warn!(
                        error = format!("{error:#}"),
                        "failed to flush materialized relay snapshot during shutdown"
                    ),
                }
            },
        ))
    }

    /// Offer the replicas of a materialized relay the newest revision of its records that this node
    /// stored, unless they were offered it already.
    fn offer_stored_relay(&self, state: &MaterializedRelayStatePersistence) {
        let Some(lsm) = state.unoffered_lsm() else {
            return;
        };
        let materialized = state.read();
        self.announce_checkpoint(materialized.placement(), materialized.replication(), lsm);
        state.record_offered();
    }

    /// Start the checkpoint writer of a node's branch-aggregated state on the cluster node that
    /// executes it, which writes it on every snapshot interval and once more when its
    /// [`CheckpointWriter`] tells it to: once its domain's stop has ended every task that changes
    /// it.
    ///
    /// While the placement has replicas, the writer also saves totals that changed at most once
    /// every publication interval and offers them, described whole, to the replicas that take
    /// offers, so a replica follows the totals without asking for them. It wakes when the totals
    /// change after it saved them, when the cluster parameters change, and when a state assignment
    /// this node publishes changes, which may give the placement replicas.
    pub(in crate::runtime) fn spawn_branch_aggregated_snapshot_task(
        &self,
        state: Arc<ReplicatedBranchAggregatedState>,
    ) -> Option<CheckpointWriter> {
        let store = self.inner.state_store.as_ref()?.clone();
        let metrics = self.inner.metrics.clone();
        let mut cadence = SnapshotCadence::new(self.state_snapshot_interval(), Instant::now());
        let mut parameters = self.cluster_parameter_installs();
        let runtime = self.clone();
        let domain = state.placement.domain.clone();
        let mut assignments = self.state_assignment_publications();
        Some(self.inner.state_snapshot_tasks.spawn_checkpoint_writer(
            &domain,
            RuntimeStateKind::BranchAggregated,
            UnitSaves::default(),
            move |last_write, mut asked| async move {
                let save_and_offer = |runtime: &Runtime| -> error_stack::Result<(), RuntimePersistenceError> {
                    let Some(snapshot) = state.snapshot_to_persist(&metrics)? else {
                        return Ok(());
                    };
                    store.persist_captured_snapshot(&state.placement, &snapshot)?;
                    state.persisted(snapshot.revision());
                    runtime.announce_checkpoint(&state.placement, state.replication(), snapshot.lsm);
                    Ok(())
                };
                // The earliest moment the writer offers changed totals again.
                let mut publication_spacing: Option<Instant> = None;
                loop {
                    nervix_primitives::task::consume_budget().await;
                    let changed = state.changed().notified();
                    tokio::pin!(changed);
                    changed.as_mut().enable();
                    parameters.borrow_and_update();
                    assignments.borrow_and_update();
                    let now = Instant::now();
                    cadence.follow(runtime.state_snapshot_interval(), now);
                    let offer_at = if state.changed_since_offer()
                        && runtime.placement_has_replicas(&state.placement)
                    {
                        Some(publication_spacing.unwrap_or(now))
                    } else {
                        None
                    };
                    nervix_primitives::select! {
                        _ = last_write.arrived() => break,
                        () = &mut changed => {}
                        _ = parameters.changed() => {}
                        _ = assignments.changed() => {}
                        () = nervix_primitives::declare_timer!(pacing, "changed metric totals reach their replicas at most once every runtime-state-publication-interval", sleep_until(offer_at.unwrap_or(now))), if offer_at.is_some() => {
                            publication_spacing = Some(Instant::now() + *runtime.inner.state_publication_interval.value());
                            state.offering();
                            if let Err(error) = save_and_offer(&runtime) {
                                warn!(error = %format_args!("{error:#}"), "failed to persist branch-aggregated state snapshot");
                            }
                        }
                        () = nervix_primitives::declare_timer!(cadence, "the branch aggregation checkpoint writer saves the totals once every state snapshot interval", sleep_until(cadence.due())) => {
                            cadence.saved(Instant::now());
                            if let Err(error) = save_and_offer(&runtime) {
                                warn!(error = %format_args!("{error:#}"), "failed to persist branch-aggregated state snapshot");
                            }
                        }
                        due = asked.asked() => match save_and_offer(&runtime) {
                            Ok(()) => asked.saved(due),
                            Err(error) => {
                                warn!(error = %format_args!("{error:#}"), "failed to persist branch-aggregated state snapshot for a sync");
                                asked.failed(due);
                            }
                        },
                    }
                }
                runtime.wait_for_slow_last_write(&state.placement).await;
                match save_and_offer(&runtime) {
                    Ok(()) => asked.leave_saved(),
                    Err(error) => warn!(
                        error = %format_args!("{error:#}"),
                        "failed to flush branch-aggregated state snapshot during shutdown"
                    ),
                }
            },
        ))
    }

    pub(in crate::runtime) fn spawn_kafka_offset_replica_poll_task(
        &self,
        shutdown_tx: &watch::Sender<bool>,
        state: KafkaOffsetSnapshotInstaller,
        copies: UnitCopies,
    ) -> Option<JoinHandle<()>> {
        let offsets = state.read();
        let primary_node = offsets.primary_node()?;
        let placement = offsets.placement().clone();
        let runtime = self.clone();
        let mut shutdown_rx = shutdown_tx.subscribe();
        let stop = shutdown_rx.clone();
        Some(nervix_primitives::task::spawn(async move {
            let offsets = state.read();
            runtime.say_ready_if_declined(&primary_node, &placement);
            let mut initial_sync_pending = true;
            loop {
                nervix_primitives::task::consume_budget().await;
                if !runtime
                    .wait_for_state_replica_sync_trigger(
                        &mut shutdown_rx,
                        offsets.replication(),
                        &copies,
                        initial_sync_pending,
                    )
                    .await
                {
                    break;
                }
                initial_sync_pending = false;
                let after = offsets.current_revision();
                let synchronized = nervix_primitives::select! {
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                        continue;
                    }
                    synchronized = runtime
                        .until_owner_answers::<nervix_interconnect::DescribeKafkaOffsets, _, _, _, _>(
                            &primary_node,
                            &stop,
                            || runtime.sync_kafka_offsets_from(&primary_node, &state, after),
                        ) => synchronized,
                };
                match synchronized {
                    Ok(revision) => {
                        runtime
                            .acknowledge_replica_copy(
                                &primary_node,
                                &placement,
                                revision,
                                || state.acknowledged_revision().ok(),
                                replica_told_to_stop(&shutdown_rx),
                            )
                            .await;
                    }
                    Err(error) => {
                        warn!(error = %format_args!("{error:#}"), "failed to sync replicated kafka offsets");
                    }
                }
            }
        }))
    }

    /// Spawn the replica task that keeps one branch-keyed entity current on this node: the
    /// entity's branch lifecycle and, for a deduplicator, window, reorderer, correlator or WASM
    /// processor or an inferencer that declares state, the state of each of its branches.
    ///
    /// The task retains the entity's lifecycle handle. [`Self::follow_branch_state_owner`] says
    /// when it asks the owner, and for what.
    pub(in crate::runtime) fn spawn_branch_state_replica_poll_task(
        &self,
        shutdown_tx: &watch::Sender<bool>,
        domain: &DomainName,
        node: &ExecutionNode,
        unit: Unit,
        local_node_id: &ClusterNodeName,
        copies: UnitCopies,
    ) -> error_stack::Result<Option<JoinHandle<()>>, StateIdentityError> {
        // A replica follows the branch lifecycle of a node that keeps one, and the state that node
        // keeps per branch, if a replica keeps it.
        if !node.keeps(OwnershipStateComponent::BranchLifecycle) {
            return Ok(None);
        }
        let branch_states = Self::replicated_branch_state(node).map(|(_, state)| state);
        let Some(primary_node) = node.unit_execution_node(unit).cloned() else {
            return Ok(None);
        };
        let branch_lru = self.owner_state_placement_for_unit(
            domain,
            RuntimeStateKind::BranchLru,
            node.kind(),
            node.identifier.clone(),
            unit,
            None,
        )?;
        let lifecycle = self.replicated_branch_lifecycle(&branch_lru);
        let shutdown_rx = shutdown_tx.subscribe();
        let owner = RemoteStateOwner::new(
            self.clone(),
            primary_node,
            local_node_id.clone(),
            lifecycle.clone(),
            shutdown_rx.clone(),
        );
        let followed = FollowedEntity {
            branch_lru,
            lifecycle,
            branch_states,
            copies,
        };
        let replica = self.clone();
        Ok(Some(nervix_primitives::task::spawn(async move {
            replica
                .follow_branch_states(&owner, &followed, shutdown_rx)
                .await;
        })))
    }

    /// Keep the branch-keyed entity `followed` current with `owner` until `shutdown_rx` ends this
    /// node's copy of it, beginning with what this node stored of it before.
    pub(in crate::runtime) async fn follow_branch_states(
        &self,
        owner: &impl StateOwner,
        followed: &FollowedEntity,
        shutdown_rx: watch::Receiver<bool>,
    ) {
        let FollowedEntity {
            branch_lru,
            lifecycle,
            ..
        } = followed;
        let schedule = AssignmentWatch::new(
            self.state_assignment_for_unit(&branch_lru.unit_ref()),
            self.state_assignment_publications(),
        );
        if let Err(error) = self.restore_replica_branch_lifecycle(branch_lru, lifecycle) {
            warn!(error = %format_args!("{error:#}"), "failed to read the stored replicated branch lifecycle");
        }
        self.say_ready_if_declined(owner.node(), branch_lru);
        self.follow_branch_state_owner(owner, followed, schedule, shutdown_rx)
            .await;
    }

    /// Run the rounds of a branch-keyed entity's replica task until the task is told to stop.
    ///
    /// The task owns everything it learns of the entity's branch checkpoints, so each round asks
    /// `owner` only what changed since the previous one. A round runs when the task starts, when
    /// the owner offers a checkpoint or what changed among the entity's branches, which the owner
    /// repeats to a replica that missed it, and when a sync finds this node's copy behind. A round
    /// whose owner leaves goes on once the owner is back, so it still reaches everything the owner
    /// holds. A round that a sync follows leaves in the entity's copies what this node holds of the
    /// branches afterwards.
    ///
    /// A round can also find a branch in a state this node's schedule does not name yet, because
    /// each node installs a schedule on its own and the owner can be ahead of this one, or in a
    /// state the schedule stopped naming while the round fetched it. The owner has nothing more to
    /// offer for that branch, so the next schedule this node installs, which `schedule` watches
    /// for, starts a round too. So does a round that read as much of the owner's catalog as one
    /// round reads and left more: the owner offers only what changes later.
    pub(super) async fn follow_branch_state_owner(
        &self,
        owner: &impl StateOwner,
        followed: &FollowedEntity,
        mut schedule: AssignmentWatch,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let FollowedEntity {
            branch_lru,
            lifecycle,
            branch_states,
            copies,
        } = followed;
        let mut checkpoints = ReplicaBranchCheckpoints::default();
        let mut initial_sync_pending = true;
        let mut catalog = CatalogRead::Finished;
        loop {
            nervix_primitives::task::consume_budget().await;
            let round = nervix_primitives::select! {
                // A stop is noticed before the rest of the catalog is read.
                biased;
                synchronize = self.wait_for_state_replica_sync_trigger(
                    &mut shutdown_rx,
                    lifecycle.replication(),
                    copies,
                    initial_sync_pending,
                ) => {
                    if !synchronize {
                        return;
                    }
                    if initial_sync_pending {
                        CatchUpRound::First
                    } else if catalog == CatalogRead::Interrupted {
                        // An offer whose catalog cursor matches the page just read must not hide
                        // the remaining pages this task already knows are unread.
                        CatchUpRound::Unread
                    } else {
                        CatchUpRound::Offered
                    }
                }
                () = schedule.replaced(), if checkpoints.awaits_schedule() => {
                    CatchUpRound::Scheduled
                }
                () = std::future::ready(()), if catalog == CatalogRead::Interrupted => {
                    CatchUpRound::Unread
                }
            };
            initial_sync_pending = false;
            // The task looks before the round's steps read the assignment, so a schedule installed
            // while the round runs starts another one if a branch waits for it.
            schedule.look();
            catalog = self
                .catch_up_replica_branches(
                    owner,
                    branch_lru,
                    lifecycle,
                    &mut checkpoints,
                    *branch_states,
                    round,
                )
                .await;
            if branch_states.is_some() && copies.is_followed() {
                let held = checkpoints.held_after_round(lifecycle).await;
                copies.record_branches(held);
            }
        }
    }

    pub(in crate::runtime) fn spawn_materialized_stream_replica_poll_task(
        &self,
        shutdown_tx: &watch::Sender<bool>,
        state: MaterializedRelaySnapshotInstaller,
        copies: UnitCopies,
    ) -> Option<JoinHandle<()>> {
        let primary_node = state.read().primary_node()?;
        let runtime = self.clone();
        let mut shutdown_rx = shutdown_tx.subscribe();
        Some(nervix_primitives::task::spawn(async move {
            let materialized = state.read();
            runtime.say_ready_if_declined(&primary_node, materialized.placement());
            let mut initial_sync_pending = true;
            loop {
                nervix_primitives::task::consume_budget().await;
                if !runtime
                    .wait_for_state_replica_sync_trigger(
                        &mut shutdown_rx,
                        materialized.replication(),
                        &copies,
                        initial_sync_pending,
                    )
                    .await
                {
                    break;
                }
                initial_sync_pending = false;
                let after = materialized.current_revision();
                let installed = runtime
                    .until_owner_answers::<nervix_interconnect::StateSyncRequest, _, _, _, _>(
                        &primary_node,
                        &shutdown_rx,
                        || {
                            runtime.install_materialized_snapshot_from(
                                &primary_node,
                                materialized,
                                &state,
                                Some(after),
                            )
                        },
                    )
                    .await;
                match installed {
                    Ok(installed) => {
                        // An owner that has nothing newer may not know that this node holds its
                        // rows. The acknowledgement of an earlier replica task can have ended with
                        // that task, and an owner that opened the relay again keeps no record of
                        // earlier ones.
                        let held = installed.unwrap_or(after);
                        // A relay without a row has nothing to acknowledge.
                        if held.lsm == 0 {
                            continue;
                        }
                        runtime
                            .acknowledge_replica_copy(
                                &primary_node,
                                materialized.placement(),
                                held,
                                || Some(materialized.current_revision()),
                                replica_told_to_stop(&shutdown_rx),
                            )
                            .await;
                    }
                    Err(error) => {
                        warn!(error = %format_args!("{error:#}"), "failed to sync replicated materialized relay state");
                    }
                }
            }
        }))
    }

    pub(in crate::runtime) fn spawn_branch_aggregated_replica_poll_task(
        &self,
        shutdown_tx: &watch::Sender<bool>,
        state: Arc<ReplicatedBranchAggregatedState>,
        copies: UnitCopies,
    ) -> Option<JoinHandle<()>> {
        let primary_node = state.primary_node()?;
        let runtime = self.clone();
        let mut shutdown_rx = shutdown_tx.subscribe();
        Some(nervix_primitives::task::spawn(async move {
            runtime.say_ready_if_declined(&primary_node, &state.placement);
            let mut initial_sync_pending = true;
            loop {
                nervix_primitives::task::consume_budget().await;
                if !runtime
                    .wait_for_state_replica_sync_trigger(
                        &mut shutdown_rx,
                        state.replication(),
                        &copies,
                        initial_sync_pending,
                    )
                    .await
                {
                    break;
                }
                initial_sync_pending = false;
                let after = state.current_revision();
                // An offer that describes the stored checkpoint whole is fetched at once; any other
                // asks the owner to describe its newest checkpoint first.
                let fetched = match state.take_offered_checkpoint() {
                    Some(offered) if nervix_models::CheckpointRevision::new(offered.lineage, offered.lsm) > after => runtime
                        .until_owner_answers::<nervix_interconnect::StateSyncRequest, _, _, _, _>(
                            &primary_node,
                            &shutdown_rx,
                            || {
                                runtime.fetch_state_checkpoint_charged(
                                    &runtime.inner.executor,
                                    &primary_node,
                                    &state.placement,
                                    &offered,
                                    nervix_interconnect::StateCheckpointRead::Published,
                                )
                            },
                        )
                        .await
                        .map(Some),
                    Some(_) | None => runtime
                        .until_owner_answers::<nervix_interconnect::StateSyncRequest, _, _, _, _>(
                            &primary_node,
                            &shutdown_rx,
                            || {
                                runtime.request_state_snapshot_with_deadline(
                                    &primary_node,
                                    &state.placement,
                                    Some(after),
                                    None,
                                )
                            },
                        )
                        .await,
                };
                match fetched {
                    Ok(Some((received, _charge))) => {
                        // The replica stores the copy before it decodes it into its aggregate, so
                        // the state it holds never lives only in memory. A store that already
                        // holds this revision or a newer one hands that one to the aggregate.
                        let snapshot = match runtime.inner.state_store.as_ref() {
                            Some(store) => {
                                let stored = match store
                                    .persist_replica_snapshot_if_newer(&state.placement, received)
                                    .await
                                {
                                    Ok(Some(installed)) => Ok(Some(installed)),
                                    Ok(None) => store.latest_snapshot(&state.placement),
                                    Err(error) => Err(error),
                                };
                                match stored {
                                    Ok(Some(snapshot)) => snapshot,
                                    Ok(None) => continue,
                                    Err(error) => {
                                        warn!(
                                            error = format!("{error:#}"),
                                            "failed to store a replicated branch-aggregated state \
                                             snapshot"
                                        );
                                        continue;
                                    }
                                }
                            }
                            None => received,
                        };
                        if let Err(error) = state.apply_snapshot(
                            &runtime.inner.metrics,
                            snapshot.revision(),
                            &snapshot.payload,
                        ) {
                            warn!(
                                error = format!("{error:#}"),
                                "failed to apply replicated branch-aggregated state snapshot"
                            );
                            continue;
                        }
                        runtime
                            .acknowledge_replica_copy(
                                &primary_node,
                                &state.placement,
                                snapshot.revision(),
                                || Some(state.current_revision()),
                                replica_told_to_stop(&shutdown_rx),
                            )
                            .await;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        warn!(error = %format_args!("{error:#}"), "failed to sync replicated branch-aggregated state");
                    }
                }
            }
        }))
    }

    /// Installs what every runtime state of `schedule`'s domain is keyed by: each node's schema
    /// fingerprint and, for a WASM processor, the guest-state generation of every branch.
    ///
    /// A node the schedule still carries keeps its identity throughout: each one is written before
    /// any stale node is dropped, so a concurrent [`Self::state_placement`] always resolves to the
    /// state the node already owns. Emptying the domain first would expose a window where a
    /// scheduled node has no identity, and a placement resolved in that window cannot address the
    /// state the node owns. Relocation rebuilds these while the relocating node's own state task is
    /// still reading them, which is exactly when that window is observed.
    pub(in crate::runtime) fn state_assignment_for_unit(
        &self,
        unit: &DomainNodeUnitRef,
    ) -> SharedStateAssignment {
        if let Some(slot) = self.inner.state_identities.get(unit) {
            return slot.clone();
        }
        // Schedule application is the single registration owner; tasks bind only after publication.
        let slot = Arc::new(ArcSwapOption::empty());
        self.inner
            .state_identities
            .insert(unit.clone(), slot.clone());
        self.inner
            .state_replication_routing
            .register_unit_assignment(unit, &slot);
        slot
    }

    #[cfg(any(test, feature = "benchmarks"))]
    pub(in crate::runtime) fn publish_state_assignment(
        &self,
        node: DomainNodeRef,
        assignment: ScheduledStateAssignment,
    ) {
        self.publish_unit_state_assignment(DomainNodeUnitRef::single(node), assignment);
    }

    /// Publishes the assignment of `unit`, and returns the replicas it names that the one before
    /// did not, while this node owns the unit under both.
    pub(in crate::runtime) fn publish_unit_state_assignment(
        &self,
        unit: DomainNodeUnitRef,
        assignment: ScheduledStateAssignment,
    ) -> BTreeSet<ClusterNodeName> {
        let assignment = StdArc::new(assignment);
        let replaced = self
            .state_assignment_for_unit(&unit)
            .rcu(|_| Some(StdArc::clone(&assignment)));
        self.announce_state_assignments();
        let Some(replaced) = replaced else {
            return BTreeSet::new();
        };
        let dispatcher = self.inner.remote_dispatcher.load();
        let Some(dispatcher) = dispatcher.as_deref() else {
            return BTreeSet::new();
        };
        assignment.replicas_named_anew(&replaced, dispatcher.local_node_id())
    }

    /// Puts back the assignment `unit` had before a change of its placement that failed.
    ///
    /// As a replica, this node can then take the offers of the owner that assignment names again.
    /// As that owner, it offers nothing anew. The committed schedule goes on naming another one, and
    /// a later schedule that gives the unit back begins a later history, in which this node offers
    /// its list of branches again ([`Self::continue_held_lifecycles`]).
    pub(in crate::runtime) fn restore_unit_state_assignment(
        &self,
        unit: &DomainNodeUnitRef,
        previous: Option<StdArc<ScheduledStateAssignment>>,
    ) {
        self.state_assignment_for_unit(unit).store(previous);
        self.announce_state_assignments();
        self.say_ready_where_declined();
    }

    /// Announce that a state assignment this node published changed, to every wait that follows
    /// a unit's replicas or owner. A waiter subscribes through
    /// [`Self::state_assignment_publications`] before it reads the assignment it waits on.
    fn announce_state_assignments(&self) {
        self.inner
            .state_assignment_publications
            .send_modify(|published| {
                *published = published
                    .checked_add(1)
                    .assured("a node publishes fewer than 2^64 state assignments");
            });
    }

    /// Install the checkpoint histories read with the committed schedule. Existing assignments
    /// are republished when only an owner's admitted run changed and the placement stayed put.
    #[cfg(test)]
    pub(crate) fn install_checkpoint_lineages(
        &self,
        lineages: &std::collections::BTreeMap<DomainNodeUnitRef, CheckpointLineage>,
        revision_plan: &PlannedClusterRevision,
        local_node_id: &ClusterNodeName,
    ) {
        self.install_checkpoint_lineages_for_domains(lineages, revision_plan, None, local_node_id);
    }

    /// Install the checkpoint histories read with the committed schedule, using the committed
    /// domain states in `domains` when available so a materialized relay whose domain restarted is
    /// recognized as starting anew rather than continuing. Existing assignments are republished
    /// when only an owner's admitted run changed and the placement stayed put.
    pub(in crate::runtime) fn install_checkpoint_lineages_for_domains(
        &self,
        lineages: &std::collections::BTreeMap<DomainNodeUnitRef, CheckpointLineage>,
        revision_plan: &PlannedClusterRevision,
        domains: Option<&std::collections::BTreeMap<DomainName, nervix_models::DomainState>>,
        local_node_id: &ClusterNodeName,
    ) {
        // Only a continuing local owner may carry its live state into the new history. The run of a
        // former owner goes on in its own history until it has stopped, so nothing it still
        // captures or saves is stamped with the new owner's.
        let continuing_units = self
            .inner
            .state_identities
            .iter()
            .filter_map(|entry| {
                let unit = entry.key();
                let lineage = *lineages.get(unit)?;
                let old = entry.value().load_full()?;
                if old.checkpoint_lineage == lineage {
                    return None;
                }
                let old_owner = old.checkpoint_owners.as_ref().is_some_and(|owners| {
                    owners.primary.as_ref() == Some(local_node_id)
                        || (owners.primary.is_none() && owners.executors.contains(local_node_id))
                });
                let desired_node = revision_plan
                    .domains
                    .get(&unit.entity.domain)?
                    .revision
                    .nodes
                    .get(&unit.entity.node)?;
                let desired = desired_node.units.get(&unit.unit)?;
                let new_owner = desired.primary_node.as_ref() == Some(local_node_id)
                    || (desired.primary_node.is_none()
                        && desired.assigned_nodes.contains(local_node_id));
                if !(old_owner && new_owner) {
                    return None;
                }
                let start_version = if let Some(committed) = domains
                    && let Some(state) = committed.get(&unit.entity.domain)
                {
                    state.start_version
                } else {
                    self.identity_start_version(&unit.entity.domain)
                };
                let identity = ScheduledStateIdentity {
                    schema_fingerprint: Self::state_schema_fingerprint(desired_node, start_version),
                    inferencer_model: desired_node.inferencer_model,
                    wasm_state_generations: desired.wasm_state_generations.clone(),
                };
                Some((
                    unit.clone(),
                    routing::ContinuingUnitHistory {
                        lineage,
                        identity: Some(identity),
                    },
                ))
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        // The assignments of the units that continue go first. An owner offers a checkpoint only in
        // the history its assignment names, and drops an offer made in another one. So whatever
        // reads the later history from a placement below finds the assignment in it.
        let mut changed = false;
        for (unit, continuing) in &continuing_units {
            let Some(entry) = self.inner.state_identities.get(unit) else {
                continue;
            };
            let Some(current) = entry.value().load_full() else {
                continue;
            };
            if current.checkpoint_lineage == continuing.lineage {
                continue;
            }
            let mut assignment = (*current).clone();
            assignment.checkpoint_lineage = continuing.lineage;
            entry.value().store(Some(StdArc::new(assignment)));
            changed = true;
        }
        let unowned = self
            .inner
            .checkpoint_lineages
            .iter()
            .filter(|entry| !lineages.contains_key(entry.key()))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for unit in unowned {
            // The run a schedule took the unit from can still go on here, whether or not the unit
            // has a next owner yet, so it keeps its histories. Only a dropped unit is forgotten.
            if revision_plan.leaves_unplaced(&unit) {
                if let Some(mut histories) = self.inner.checkpoint_lineages.get_mut(&unit) {
                    histories.follow_no_owner();
                }
                continue;
            }
            self.inner.checkpoint_lineages.remove(&unit);
        }
        for (unit, lineage) in lineages {
            let run = if continuing_units.contains_key(unit) {
                UnitRun::Continues
            } else if revision_plan.executes_on(unit, local_node_id) {
                UnitRun::Begins
            } else {
                UnitRun::Elsewhere
            };
            if let Some(mut histories) = self.inner.checkpoint_lineages.get_mut(unit) {
                histories.follow(*lineage, run);
                continue;
            }
            self.inner
                .checkpoint_lineages
                .insert(unit.clone(), (*lineage).into());
        }
        let continuing_offers = self
            .inner
            .state_replication_routing
            .continue_checkpoint_lineages(&continuing_units, local_node_id);
        if changed {
            self.announce_state_assignments();
        }
        self.continue_held_lifecycles(&continuing_units);
        self.spawn_continuing_offers(continuing_offers);
        // An owner that goes on into a later history keeps on record that this node refused its
        // offers for good in the one before. Where the placement stayed put, nothing but this has
        // this node look at that refusal again.
        self.say_ready_where_declined();
    }

    /// The announcements of every change of a state assignment this node published.
    pub(in crate::runtime) fn state_assignment_publications(&self) -> watch::Receiver<u64> {
        self.inner.state_assignment_publications.subscribe()
    }

    /// Publishes the identity `revision` gives each unit of its domain and withdraws every unit it
    /// no longer names.
    pub(in crate::runtime) fn install_state_identities(&self, revision: &ExecutionRevision) {
        self.install_state_identities_except(revision, &BTreeSet::new());
    }

    /// Publishes the identity `revision` gives each unit of its domain, except the units in `kept`,
    /// which keep the one they have, and withdraws every unit it no longer names.
    pub(in crate::runtime) fn install_state_identities_except(
        &self,
        revision: &ExecutionRevision,
        kept: &BTreeSet<DomainNodeUnitRef>,
    ) {
        self.install_state_identities_from_nodes(&revision.domain, revision.nodes.values(), kept);
    }

    /// Publishes the identity `revision` gives each unit of its domain and leaves the units it no
    /// longer names as installed. A swap that can still fail publishes them this way: a restore
    /// then finds what this node holds for each of those units, and its replication, in place. Once
    /// the swap can't fail any more, [`Self::withdraw_unscheduled_state_identities`] ends them.
    pub(in crate::runtime) fn publish_state_identities(&self, revision: &ExecutionRevision) {
        let published = self.publish_state_identities_from_nodes(
            &revision.domain,
            revision.nodes.values(),
            &BTreeSet::new(),
        );
        self.follow_published_identities(published.named);
    }

    /// Catches up what waited for the assignments this node just published. As a replica, this node
    /// can take the offers of an owner it answered that it was not ready. As an owner, it offers
    /// the newest copies to the replicas in `named`, which those assignments name anew.
    fn follow_published_identities(&self, named: NamedReplicas) {
        self.say_ready_where_declined();
        self.offer_newest_to_named_replicas(named);
    }

    /// Withdraws every unit of `revision`'s domain the revision no longer names, after
    /// [`Self::publish_state_identities`] published the others.
    pub(in crate::runtime) fn withdraw_unscheduled_state_identities(
        &self,
        revision: &ExecutionRevision,
    ) {
        // This swap can no longer roll back. A source replica in a forced takeover now stops
        // confirming the former owner's history, even when it was not the takeover destination.
        self.inner
            .replica_acknowledgement_gates
            .installed_for_revision(revision);
        let mut scheduled = HashSet::default();
        for node in revision.nodes.values() {
            let entity = node.identity().in_domain(&revision.domain);
            for unit in node.units.keys() {
                scheduled.insert(DomainNodeUnitRef::new(entity.clone(), *unit));
            }
        }
        self.retain_state_identities(&revision.domain, &scheduled);
    }

    /// Publishes the identity `revision` gives each unit of `node`, leaving the identity of every
    /// other unit as installed. A part a swap stops before it installs every identity writes its
    /// last state under the identity its replacement reads, as it would once all are installed.
    pub(in crate::runtime) fn install_state_identities_of(
        &self,
        revision: &ExecutionRevision,
        node: &NodeRef,
    ) {
        let Some(scheduled) = revision.nodes.get(node) else {
            return;
        };
        let start_version = self.identity_start_version(&revision.domain);
        let mut named = NamedReplicas::default();
        for (unit, execution) in &scheduled.units {
            self.publish_scheduled_unit_identity(
                &revision.domain,
                start_version,
                scheduled,
                *unit,
                execution,
                &mut named,
            );
        }
        self.follow_published_identities(named);
    }

    /// Installs the identity of one unit without changing the other units of its node.
    pub(in crate::runtime) fn install_state_identity_for_unit(
        &self,
        revision: &ExecutionRevision,
        owner: &NodeRef,
        unit: Unit,
    ) {
        if let Some(node) = revision.nodes.get(owner)
            && let Some(execution) = node.units.get(&unit)
        {
            let mut named = NamedReplicas::default();
            self.publish_scheduled_unit_identity(
                &revision.domain,
                self.identity_start_version(&revision.domain),
                node,
                unit,
                execution,
                &mut named,
            );
            self.follow_published_identities(named);
        }
    }

    fn install_state_identities_from_nodes<'a>(
        &self,
        domain: &DomainName,
        nodes: impl Iterator<Item = &'a ExecutionNode>,
        kept: &BTreeSet<DomainNodeUnitRef>,
    ) {
        let published = self.publish_state_identities_from_nodes(domain, nodes, kept);
        self.retain_state_identities(domain, &published.units);
        self.follow_published_identities(published.named);
    }

    /// Publishes the identity of every unit of `nodes` except those in `kept`.
    fn publish_state_identities_from_nodes<'a>(
        &self,
        domain: &DomainName,
        nodes: impl Iterator<Item = &'a ExecutionNode>,
        kept: &BTreeSet<DomainNodeUnitRef>,
    ) -> PublishedIdentities {
        let start_version = self.identity_start_version(domain);
        let mut published = PublishedIdentities::default();
        for node in nodes {
            for (unit, execution) in &node.units {
                let key = DomainNodeUnitRef::new(node.identity.in_domain(domain), *unit);
                if !kept.contains(&key) {
                    self.publish_scheduled_unit_identity(
                        domain,
                        start_version,
                        node,
                        *unit,
                        execution,
                        &mut published.named,
                    );
                }
                published.units.insert(key);
            }
        }
        published
    }

    /// The start of `domain` that qualifies the identity of its materialized relay state: the
    /// installed start, or the first one before any is installed.
    fn identity_start_version(&self, domain: &DomainName) -> u64 {
        match self.inner.domains.get(domain) {
            Some(state) => state.start_version,
            None => 0,
        }
    }

    /// Publishes the identity and checkpoint owners the schedule gives `unit` of `node`, and notes
    /// in `named` the replicas that gives the unit anew while this node goes on owning it.
    fn publish_scheduled_unit_identity(
        &self,
        domain: &DomainName,
        start_version: u64,
        node: &ExecutionNode,
        unit: Unit,
        execution: &ExecutionUnit,
        named: &mut NamedReplicas,
    ) {
        let executors = execution
            .assigned_nodes
            .iter()
            .filter(|owner| {
                node.executes_on_every_cluster_node
                    || execution
                        .primary_node
                        .as_ref()
                        .is_none_or(|primary| primary == *owner)
            })
            .cloned()
            .collect();
        let replicas = execution.replica_nodes().into_iter().cloned().collect();
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), node.kind(), node.identifier.clone()),
            unit,
        );
        let checkpoint_lineage = self.owner_lineage_of_unit(&key);
        let named_anew = self.publish_unit_state_assignment(
            key.clone(),
            ScheduledStateAssignment {
                checkpoint_lineage,
                identity: ScheduledStateIdentity {
                    schema_fingerprint: Self::state_schema_fingerprint(node, start_version),
                    inferencer_model: node.inferencer_model,
                    wasm_state_generations: execution.wasm_state_generations.clone(),
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: execution.execution_node().cloned(),
                    executors,
                    replicas,
                }),
            },
        );
        named.note(&key, named_anew);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn install_schedule_state_identities(
        &self,
        scheduled: &ScheduledDomain,
    ) {
        let nodes = scheduled
            .nodes()
            .map(|placed| ExecutionNode::from_scheduled(placed, scheduled))
            .collect::<Vec<_>>();
        self.install_state_identities_from_nodes(
            scheduled.domain(),
            nodes.iter(),
            &BTreeSet::new(),
        );
    }

    /// Before cluster assignment, preserve an existing guest-state generation while installing
    /// the schema identities of the unplaced revision.
    #[cfg(test)]
    pub(in crate::runtime) fn install_state_identities_from_unplaced_revision(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
    ) {
        self.install_state_identities_from_unplaced_nodes(domain, revision.nodes.values());
    }

    #[cfg(test)]
    fn install_state_identities_from_unplaced_nodes<'a>(
        &self,
        domain: &DomainName,
        nodes: impl Iterator<Item = &'a ExecutionNode>,
    ) {
        let start_version = match self.inner.domains.get(domain) {
            Some(state) => state.start_version,
            None => 0,
        };
        let mut active = HashSet::default();
        for node in nodes {
            let node_ref =
                DomainNodeRef::node_in(domain.clone(), node.kind(), node.identifier.clone());
            let schema_fingerprint = Self::state_schema_fingerprint(node, start_version);
            for unit in node.units.keys() {
                let key = DomainNodeUnitRef::new(node_ref.clone(), *unit);
                let slot = self.state_assignment_for_unit(&key);
                let mut assignment = match slot.load_full() {
                    Some(current) => (*current).clone(),
                    None => ScheduledStateAssignment {
                        checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
                        identity: ScheduledStateIdentity {
                            schema_fingerprint,
                            inferencer_model: node.inferencer_model,
                            wasm_state_generations: None,
                        },
                        checkpoint_owners: None,
                    },
                };
                assignment.identity.schema_fingerprint = schema_fingerprint;
                assignment.identity.inferencer_model = node.inferencer_model;
                slot.store(Some(StdArc::new(assignment)));
                self.announce_state_assignments();
                active.insert(key);
            }
        }
        self.retain_state_identities(domain, &active);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn install_state_identities_from_graph(
        &self,
        domain: &DomainName,
        nodes: &[NodeSchedule],
    ) {
        let scheduled = ScheduledDomain::new(domain.clone(), nodes.to_vec(), Vec::new());
        let nodes = scheduled
            .nodes()
            .map(|placed| ExecutionNode::from_scheduled(placed, &scheduled))
            .collect::<Vec<_>>();
        self.install_state_identities_from_unplaced_nodes(domain, nodes.iter());
    }

    /// The fingerprint every schema-bound runtime state of `node` is keyed by in a domain started
    /// `start_version` times.
    ///
    /// Materialized relay state also belongs to the domain start that began it, so a START resets
    /// it: its fingerprint covers the start version beside the node's schemas.
    fn state_schema_fingerprint(node: &ExecutionNode, start_version: u64) -> SchemaFingerprint {
        if !node.materialized_relay {
            return node.schema_fingerprint;
        }
        node.schema_fingerprint.materialized_at(start_version)
    }

    pub(in crate::runtime) fn clear_state_identities(&self, domain: &DomainName) {
        self.retain_state_identities(domain, &HashSet::default());
    }

    /// Drops the identities of `domain` that `keep` no longer names, leaving the rest in place.
    ///
    /// What this node holds in memory for a unit ends together with the unit's identity. A later
    /// schedule that names the unit again publishes another assignment for it, and whatever stayed
    /// would keep following the one this emptied.
    fn retain_state_identities(&self, domain: &DomainName, keep: &HashSet<DomainNodeUnitRef>) {
        let stale = self
            .inner
            .state_identities
            .iter()
            .filter_map(|entry| {
                (&entry.key().entity.domain == domain && !keep.contains(entry.key()))
                    .then(|| entry.key().clone())
            })
            .collect::<Vec<_>>();
        if stale.is_empty() {
            return;
        }
        for key in stale {
            if let Some(slot) = self.inner.state_identities.get(&key) {
                slot.store(None);
            }
            self.inner.state_identities.remove(&key);
            self.inner.state_replication_routing.withdraw_unit(&key);
        }
        let dropped = |placement: &RuntimeStatePlacement| {
            &placement.domain == domain && !keep.contains(&placement.unit_ref())
        };
        self.end_guest_lifetimes(dropped);
        self.end_held_states(dropped);
        self.announce_state_assignments();
    }

    /// The placement of `branch_key`'s state of `state` in the `Single` unit of an unpartitioned
    /// node, for tests that place state outside any partition.
    #[cfg(test)]
    pub(in crate::runtime) fn state_placement(
        &self,
        domain: &DomainName,
        state: RuntimeStateKind,
        kind: ModelKind,
        identifier: impl Into<ModelName>,
        branch_key: Option<BranchKey>,
    ) -> error_stack::Result<RuntimeStatePlacement, StateIdentityError> {
        self.owner_state_placement_for_unit(
            domain,
            state,
            kind,
            identifier,
            nervix_models::Unit::SINGLE,
            branch_key,
        )
    }

    /// Clone one published history handle. The shard guard is released before a frame uses it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one placed unit reads its published checkpoint history handle",
            key = "scheduled unit",
            bound = "one shard lookup and handle clone; no guard survives the call"
        )
    )]
    fn checkpoint_lineage_for_unit(
        &self,
        node: &DomainNodeUnitRef,
        history: UnitHistory,
        fallback: CheckpointLineage,
    ) -> CheckpointLineageHandle {
        if let Some(histories) = self.inner.checkpoint_lineages.get(node)
            && let Some(lineage) = histories.of(history)
        {
            return lineage.clone();
        }
        fallback.into()
    }

    /// The history this node's own run of `unit` is in, whoever owns the unit by now, also when no
    /// node does. A unit that no schedule named an owner of is in none, and is run by this process
    /// alone.
    pub(in crate::runtime) fn run_lineage_of_unit(
        &self,
        unit: &DomainNodeUnitRef,
    ) -> CheckpointLineage {
        self.checkpoint_lineage_for_unit(unit, UnitHistory::LocalRun, CheckpointLineage::new(0))
            .current()
    }

    /// Whether this node's own run of `unit` forms its state in the history `lineage`. A schedule
    /// publishes the unit's assignment in a later history before the run follows it there. A unit
    /// without a committed history of its own is in the one its assignment names.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a sync reads the history of a unit's run once as it looks the unit up"
        )
    )]
    pub(in crate::runtime) fn runs_in_history(
        &self,
        unit: &DomainNodeUnitRef,
        lineage: CheckpointLineage,
    ) -> bool {
        match self.inner.checkpoint_lineages.get(unit) {
            Some(histories) => histories
                .of(UnitHistory::LocalRun)
                .is_some_and(|handle| handle.current() == lineage),
            None => true,
        }
    }

    /// The history of the committed owner of `unit`, as the schedule this node read last names it.
    /// A unit without a committed owner is in the first history.
    pub(super) fn owner_lineage_of_unit(&self, unit: &DomainNodeUnitRef) -> CheckpointLineage {
        self.checkpoint_lineage_for_unit(
            unit,
            UnitHistory::CommittedOwner,
            CheckpointLineage::new(0),
        )
        .current()
    }

    /// Whether the schedule this node read last took `unit` from this node, whose own run of it goes
    /// on until it stops. Another node owns the unit then, or none does. A unit the schedule dropped
    /// is not one of them: this node keeps no histories of it.
    pub(in crate::runtime) fn run_lost_unit(&self, unit: &DomainNodeUnitRef) -> bool {
        match self.inner.checkpoint_lineages.get(unit) {
            Some(histories) => histories.run_lost_unit(),
            None => false,
        }
    }

    /// The placement of runtime state of `state` for `branch_key` in `unit`, in the identity the
    /// committed schedule publishes for its node and in the history of the unit's committed owner.
    ///
    /// Branch-aggregated metrics and Kafka offsets depend on no schema and are placed without one.
    /// Every other kind is placed under the schema fingerprint the schedule publishes for the node,
    /// and WASM guest state also in the generation it names for the branch, so neither can be
    /// placed for a node that no schedule has published them for.
    ///
    /// A replica, a transfer and a read find the owner's state here. What this node's own run of
    /// the unit saves is placed by [`Self::run_state_placement_for_unit`].
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a record, frame or checkpoint poll resolves one unit's published state \
                      identity"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the typed model-name conversion")
    )]
    pub(in crate::runtime) fn owner_state_placement_for_unit(
        &self,
        domain: &DomainName,
        state: RuntimeStateKind,
        kind: ModelKind,
        identifier: impl Into<ModelName>,
        unit: nervix_models::Unit,
        branch_key: Option<BranchKey>,
    ) -> error_stack::Result<RuntimeStatePlacement, StateIdentityError> {
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), kind, identifier.into()),
            unit,
        );
        self.place_unit_state(unit, UnitHistory::CommittedOwner, state, branch_key)
    }

    /// The placement [`Self::owner_state_placement_for_unit`] names, in the history in which this
    /// node's own run of `unit` forms its state.
    ///
    /// Whatever a run saves, a branch's state as well as the list of its branches, is placed here.
    /// The two histories differ from the moment this node learns that another node owns the unit
    /// until it runs the unit again.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a running unit resolves its own published state identity as it saves its \
                      branches or begins one"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the typed model-name conversion")
    )]
    pub(in crate::runtime) fn run_state_placement_for_unit(
        &self,
        domain: &DomainName,
        state: RuntimeStateKind,
        kind: ModelKind,
        identifier: impl Into<ModelName>,
        unit: nervix_models::Unit,
        branch_key: Option<BranchKey>,
    ) -> error_stack::Result<RuntimeStatePlacement, StateIdentityError> {
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), kind, identifier.into()),
            unit,
        );
        self.place_unit_state(unit, UnitHistory::LocalRun, state, branch_key)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a record, frame or checkpoint poll resolves one unit's published state \
                      identity"
        )
    )]
    fn place_unit_state(
        &self,
        unit: DomainNodeUnitRef,
        history: UnitHistory,
        state: RuntimeStateKind,
        branch_key: Option<BranchKey>,
    ) -> error_stack::Result<RuntimeStatePlacement, StateIdentityError> {
        let (state, checkpoint_lineage) = match state {
            RuntimeStateKind::BranchAggregated
            | RuntimeStateKind::KafkaOffset
            | RuntimeStateKind::Correlator
            | RuntimeStateKind::Deduplicator
            | RuntimeStateKind::MaterializedRelay
            | RuntimeStateKind::WasmProcessor
            | RuntimeStateKind::WindowProcessor
            | RuntimeStateKind::Inferencer
            | RuntimeStateKind::Reorderer
            | RuntimeStateKind::BranchLru => {
                let assignment = self
                    .inner
                    .state_replication_routing
                    .assignment_for_unit(&unit)
                    .and_then(|slot| slot.load_full());
                let Some(assignment) = assignment else {
                    return Err(Report::new(StateIdentityError::SchemaFingerprint {
                        domain: unit.entity.domain,
                        kind: unit.entity.node.kind,
                        identifier: unit.entity.node.identifier,
                    }));
                };
                let Some(state) = assignment.identity.state_of(state) else {
                    return Err(Report::new(StateIdentityError::GuestGeneration {
                        domain: unit.entity.domain,
                        kind: unit.entity.node.kind,
                        identifier: unit.entity.node.identifier,
                    }));
                };
                if !cfg!(test) && assignment.checkpoint_lineage.raft_index() == 0 {
                    return Err(Report::new(StateIdentityError::CheckpointLineage {
                        domain: unit.entity.domain,
                        kind: unit.entity.node.kind,
                        identifier: unit.entity.node.identifier,
                    }));
                }
                let lineage =
                    self.checkpoint_lineage_for_unit(&unit, history, assignment.checkpoint_lineage);
                (state, lineage)
            }
        };
        Ok(RuntimeStatePlacement {
            checkpoint_lineage,
            domain: unit.entity.domain,
            state,
            kind: unit.entity.node.kind,
            identifier: unit.entity.node.identifier,
            unit: unit.unit,
            branch_key,
        })
    }

    /// The placement of `processor`'s guest state for the branch of `branch_key` in `unit`, in the
    /// generation the branch runs: the one it started of its own, `own`, while the unit's
    /// generations still admit it, and every branch's otherwise. It is placed in the history of the
    /// unit's committed owner, as [`Self::owner_state_placement_for_unit`] places other state.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a handoff, recovery, or departure resolves one unit's published guest state \
                      identity"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the typed model-name conversion")
    )]
    pub(in crate::runtime) fn owner_wasm_state_placement_for_branch(
        &self,
        domain: &DomainName,
        processor: impl Into<ModelName>,
        unit: nervix_models::Unit,
        branch_key: Option<BranchKey>,
        own: Option<nervix_models::WasmStateGeneration>,
    ) -> error_stack::Result<RuntimeStatePlacement, StateIdentityError> {
        self.place_wasm_branch_state(
            domain,
            processor.into(),
            unit,
            UnitHistory::CommittedOwner,
            branch_key,
            own,
        )
    }

    /// The placement of `entry`'s replicated branch state `state` in `unit` of `node`, in the
    /// owner's history. For a WASM processor, the branch runs the newer of the generation its
    /// lifecycle `entry` lists and the one its parametrizer partition's view records for that
    /// lifetime, bounded by the unit's committed generations.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a handoff or forced recovery resolves each branch entry's published state \
                      identity"
        )
    )]
    pub(in crate::runtime) fn owner_branch_state_placement_for_entry(
        &self,
        domain: &DomainName,
        state: RuntimeStateKind,
        node: &ExecutionNode,
        unit: nervix_models::Unit,
        entry: &BranchSnapshotEntry<Option<BranchKey>>,
    ) -> error_stack::Result<RuntimeStatePlacement, StateIdentityError> {
        if state == RuntimeStateKind::WasmProcessor {
            let from_lifecycle = entry.wasm.generation_of(&node.identifier);
            let from_partition = entry
                .key
                .as_ref()
                .zip(
                    node.resolved_parametrization
                        .as_ref()
                        .and_then(|parametrization| parametrization.parametrizer()),
                )
                .and_then(|(key, parametrizer)| {
                    self.recorded_branch_wasm_generation(
                        domain,
                        parametrizer,
                        unit,
                        key,
                        entry.incarnation,
                        &node.identifier,
                    )
                });
            return self.owner_wasm_state_placement_for_branch(
                domain,
                node.identifier.clone(),
                unit,
                entry.key.clone(),
                from_lifecycle.max(from_partition),
            );
        }
        self.owner_state_placement_for_unit(
            domain,
            state,
            node.kind(),
            node.identifier.clone(),
            unit,
            entry.key.clone(),
        )
    }

    /// The placement of `processor`'s guest state for the branch of `branch_key` in `unit`, in the
    /// generation the branch runs: the one it started of its own, `own`, while the unit's
    /// generations still admit it, and every branch's otherwise. It is placed in the history in
    /// which this node's own run of `unit` forms its state, as
    /// [`Self::run_state_placement_for_unit`] places other state.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a running unit resolves its own published guest state identity as it begins \
                      or resets a branch"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the typed model-name conversion")
    )]
    pub(in crate::runtime) fn run_wasm_state_placement_for_branch(
        &self,
        domain: &DomainName,
        processor: impl Into<ModelName>,
        unit: nervix_models::Unit,
        branch_key: Option<BranchKey>,
        own: Option<nervix_models::WasmStateGeneration>,
    ) -> error_stack::Result<RuntimeStatePlacement, StateIdentityError> {
        self.place_wasm_branch_state(
            domain,
            processor.into(),
            unit,
            UnitHistory::LocalRun,
            branch_key,
            own,
        )
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a branch's creation, restore or reset resolves one unit's published guest \
                      state identity"
        )
    )]
    fn place_wasm_branch_state(
        &self,
        domain: &DomainName,
        identifier: ModelName,
        unit: nervix_models::Unit,
        history: UnitHistory,
        branch_key: Option<BranchKey>,
        own: Option<nervix_models::WasmStateGeneration>,
    ) -> error_stack::Result<RuntimeStatePlacement, StateIdentityError> {
        let kind = ModelKind::WasmProcessor;
        let node = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), kind, identifier.clone()),
            unit,
        );
        let assignment = self
            .inner
            .state_replication_routing
            .assignment_for_unit(&node)
            .and_then(|slot| slot.load_full());
        let Some(assignment) = assignment else {
            return Err(Report::new(StateIdentityError::SchemaFingerprint {
                domain: domain.clone(),
                kind,
                identifier,
            }));
        };
        let Some(generations) = assignment.identity.wasm_state_generations.as_ref() else {
            return Err(Report::new(StateIdentityError::GuestGeneration {
                domain: domain.clone(),
                kind,
                identifier,
            }));
        };
        if !cfg!(test) && assignment.checkpoint_lineage.raft_index() == 0 {
            return Err(Report::new(StateIdentityError::CheckpointLineage {
                domain: domain.clone(),
                kind,
                identifier,
            }));
        }
        let checkpoint_lineage =
            self.checkpoint_lineage_for_unit(&node, history, assignment.checkpoint_lineage);
        Ok(RuntimeStatePlacement {
            checkpoint_lineage,
            domain: domain.clone(),
            state: RuntimeState::WasmProcessor {
                schema: assignment.identity.schema_fingerprint,
                generation: generations.of_branch(own),
            },
            kind,
            identifier,
            unit,
            branch_key,
        })
    }

    /// Whether `placement` still names the state the committed schedule keys this node's state by.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    pub(in crate::runtime) fn runtime_state_placement_is_current(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> bool {
        let Some(slot) = self.inner.state_replication_routing.assignment(placement) else {
            return false;
        };
        let Some(assignment) = slot.load_full() else {
            return false;
        };
        assignment.names(placement)
    }

    pub(in crate::runtime) fn purge_stale_runtime_state(
        &self,
        domain: &DomainName,
    ) -> Result<(), error_stack::Report<RuntimePersistenceError>> {
        self.inner.state_replication_routing.purge_stale(domain);
        let stale = |placement: &RuntimeStatePlacement| {
            &placement.domain == domain && !self.runtime_state_placement_is_current(placement)
        };
        self.end_guest_lifetimes(stale);
        self.end_held_states(stale);
        // Every unit this revision places here took what was prepared for it. What is left was
        // prepared by an application that failed, for a unit this one places elsewhere.
        self.inner
            .restored_materialized_stream_states
            .retain(|placement, _| &placement.domain != domain || placement.branch_key.is_some());
        if let Some(store) = self.inner.state_store.as_ref() {
            let current = self
                .inner
                .state_identities
                .iter()
                .filter_map(|entry| {
                    let key = entry.key();
                    if &key.entity.domain != domain {
                        return None;
                    }
                    let assignment = entry.load_full()?;
                    Some((
                        nervix_models::NodeUnitRef::new(key.entity.node.clone(), key.unit),
                        assignment.identity.clone(),
                    ))
                })
                .collect::<HashMap<_, _>>();
            store.purge_stale_state_identities(domain, &current)?;
        }
        Ok(())
    }

    pub(in crate::runtime) fn clear_runtime_state_for_domain(&self, domain: &DomainName) {
        self.inner.state_replication_routing.retire_domain(domain);
        self.forget_drop_ledger(domain);
        self.inner
            .reingestor_discards
            .retain(|key, _| &key.domain != domain);
        self.end_held_states(|placement| &placement.domain == domain);
    }
}

// An explicit `Default`, because the modeled `ArcSwap` of a Shuttle build has none of its own. It
// follows every other implementation of this module, so theirs keep the identities the branch
// ownership baseline pins.
impl Default for StateSnapshotTasks {
    fn default() -> Self {
        Self {
            tracker: TaskTracker::default(),
            stopping: CancellationToken::default(),
            domains: DashMap::default(),
            abandoned_last_writes: nervix_primitives::publication::ArcSwap::from_pointee(
                std::collections::BTreeSet::new(),
            ),
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "tasks_shuttle_tests.rs"]
mod shuttle_tests;
