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

use nervix_checkpoint_replication::SaveShare;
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
/// deduplicator and window branch, and the [`CheckpointWriter`] of the state each scheduled node's
/// placement keeps on this node.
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
    /// The task wakes when the branch task's live state turns dirty after a publication and when
    /// the branch task publishes. It asks the branch task to publish a changed state at most once
    /// every publication interval, so replicas follow the branch without anything reading its live
    /// state. A publication the state has not saved yet is saved once per snapshot interval, and a
    /// window's first running copy after a final one at once. A clean branch whose publication is
    /// saved holds no timer. When the branch stops, the task saves what was published last,
    /// including when the branch task is gone and can no longer publish.
    ///
    /// When a sync asks `saves` for a save, the task has the branch publish what it changed and
    /// saves that at once, whatever its interval. A branch that ends meanwhile answers with its
    /// last write.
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
                        if changed.is_err() || *shutdown_rx.borrow() {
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
                            // a sync. After any other the sync looks the unit up again.
                            if saved && publication.is_ok() && !state.is_live_dirty() {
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
                    // A branch that takes no more requests is ending, and its last write answers.
                    due = asked.asked(), if !snapshot_requests.is_closed() => {
                        let saved = match state.request_publication(&snapshot_requests).await {
                            Ok(()) => {
                                let executor = saves.executor(&runtime.inner.executor);
                                runtime.persist_branch_state(&state, &store, &executor, &reporter).await
                            }
                            Err(_) if snapshot_requests.is_closed() => continue,
                            Err(error) => {
                                if !R::REPORTS_FAILURES || reporter.failed(&runtime) {
                                    warn!(
                                        kind = state.placement().kind.as_str(),
                                        error = %format_args!("{error:#}"),
                                        "failed to publish branch state for a sync"
                                    );
                                }
                                false
                            }
                        };
                        if saved {
                            asked.saved(due);
                        } else {
                            asked.failed(due);
                        }
                    }
                }
            }
        }))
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

    /// Write what a branch that has stopped published last, and offer the checkpoint to its
    /// replicas. Answers whether that publication is saved.
    pub(super) async fn persist_stopped_branch_state<R: SnapshotFailureReporter>(
        &self,
        state: &PublishedBranchState,
        store: &RuntimeStateStore,
        reporter: &R,
    ) -> bool {
        self.wait_for_slow_last_write(state.placement()).await;
        let persisted = state
            .persist_published(store, &self.inner.executor, &self.inner.snapshot_staging)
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
        let persisted = state
            .persist_published(store, executor, &self.inner.snapshot_staging)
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
    /// of its replicas, which writes them on every snapshot interval and once more when its
    /// [`CheckpointWriter`] tells it to: once its domain's stop has ended the relay's state task,
    /// which applies what the relay still delivers as it stops, and every other task that changes
    /// the records.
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
        Some(self.inner.state_snapshot_tasks.spawn_checkpoint_writer(
            &domain,
            RuntimeStateKind::MaterializedRelay,
            saves,
            move |last_write, mut asked| async move {
                let save_and_offer =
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
                        state.record_persisted(revision);
                        runtime.announce_checkpoint(
                            &placement, materialized.replication(), revision.lsm,
                        );
                        Ok::<(), Report<RuntimePersistenceError>>(())
                    };
                loop {
                    nervix_primitives::task::consume_budget().await;
                    parameters.borrow_and_update();
                    cadence.follow(runtime.state_snapshot_interval(), Instant::now());
                    nervix_primitives::select! {
                        _ = last_write.arrived() => break,
                        _ = parameters.changed() => {}
                        () = nervix_primitives::declare_timer!(cadence, "the materialized relay checkpoint writer saves the records once every state snapshot interval", sleep_until(cadence.due())) => {
                            cadence.saved(Instant::now());
                            if let Err(error) = save_and_offer(&executor).await {
                                warn!(error = format!("{error:#}"), "failed to persist materialized relay snapshot");
                            }
                        }
                        due = asked.asked() => match save_and_offer(&asked_executor).await {
                            Ok(()) => asked.saved(due),
                            Err(error) => {
                                warn!(error = format!("{error:#}"), "failed to persist materialized relay snapshot for a sync");
                                asked.failed(due);
                            }
                        },
                    }
                }
                let placement = state.read().placement().clone();
                runtime.wait_for_slow_last_write(&placement).await;
                match save_and_offer(&executor).await {
                    Ok(()) => asked.leave_saved(),
                    Err(error) => warn!(
                        error = format!("{error:#}"),
                        "failed to flush materialized relay snapshot during shutdown"
                    ),
                }
            },
        ))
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
                            || runtime.sync_kafka_offsets_from(&primary_node, &state, after),
                        ) => synchronized,
                };
                match synchronized {
                    Ok(revision) => {
                        let dispatcher = runtime.inner.remote_dispatcher.load_full();
                        if let Some(dispatcher) = dispatcher
                            && let Err(error) = dispatcher
                                .dispatch(
                                    &primary_node,
                                    Envelope::Control(
                                        nervix_interconnect::ControlEnvelope::StateReplicationAck(
                                            nervix_interconnect::StateReplicationAck {
                                                placement: placement.to_remote(),
                                                lineage: revision.lineage,
                                                lsm: revision.lsm,
                                            },
                                        ),
                                    ),
                                )
                                .await
                        {
                            warn!(node_id = %dispatcher.local_node_id(), error = %format_args!("{error:#}"), "failed to acknowledge replicated kafka offset snapshot");
                        }
                    }
                    Err(error) => {
                        warn!(error = %format_args!("{error:#}"), "failed to sync replicated kafka offsets");
                    }
                }
            }
        }))
    }

    /// Spawn the replica task that keeps one branch-keyed entity current on this node: the
    /// entity's branch lifecycle and, for a deduplicator, window, reorderer or WASM processor or
    /// an inferencer that declares state, the state of each of its branches.
    ///
    /// The task retains the entity's lifecycle handle and owns everything it learns of the
    /// entity's branch checkpoints, so each round asks the owner only what changed since the
    /// previous one. It runs a round when it starts, whenever the owner announces a checkpoint,
    /// which the owner repeats to a replica that missed one, and when a sync finds this node's copy
    /// behind. A round that a sync follows leaves in `copies` what this node holds of the branches
    /// afterwards.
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
        let owner = RemoteStateOwner::new(self.clone(), primary_node, local_node_id.clone());
        let replica = self.clone();
        let shutdown_rx = shutdown_tx.subscribe();
        Ok(Some(nervix_primitives::task::spawn(async move {
            replica
                .follow_branch_states(
                    owner,
                    branch_lru,
                    lifecycle,
                    branch_states,
                    copies,
                    shutdown_rx,
                )
                .await;
        })))
    }

    /// Keep the branch-keyed entity whose branch lifecycle `branch_lru` places current with `owner`
    /// until `shutdown_rx` ends this node's copy of it: the lifecycle in `lifecycle`, and the
    /// entity's `branch_states` when it keeps state per branch.
    pub(in crate::runtime) async fn follow_branch_states(
        &self,
        owner: impl StateOwner,
        branch_lru: RuntimeStatePlacement,
        lifecycle: Arc<ReplicatedBranchLifecycle>,
        branch_states: Option<RuntimeStateKind>,
        copies: UnitCopies,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        if let Err(error) = self.restore_replica_branch_lifecycle(&branch_lru, &lifecycle) {
            warn!(error = %format_args!("{error:#}"), "failed to read the stored replicated branch lifecycle");
        }
        self.say_ready_if_declined(owner.node(), &branch_lru);
        let mut checkpoints = ReplicaBranchCheckpoints::default();
        let mut initial_sync_pending = true;
        loop {
            nervix_primitives::task::consume_budget().await;
            if !self
                .wait_for_state_replica_sync_trigger(
                    &mut shutdown_rx,
                    lifecycle.replication(),
                    &copies,
                    initial_sync_pending,
                )
                .await
            {
                break;
            }
            let round = if initial_sync_pending {
                CatchUpRound::First
            } else {
                CatchUpRound::Offered
            };
            initial_sync_pending = false;
            self.catch_up_replica_branches(
                &owner,
                &branch_lru,
                &lifecycle,
                &mut checkpoints,
                branch_states,
                round,
            )
            .await;
            if branch_states.is_some() && copies.is_followed() {
                let held = checkpoints.held_after_round(&lifecycle).await;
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
                    Ok(Some(revision)) => {
                        let dispatcher = runtime.inner.remote_dispatcher.load_full();
                        if let Some(dispatcher) = dispatcher
                            && let Err(error) = dispatcher
                                .dispatch(
                                    &primary_node,
                                    Envelope::Control(
                                        nervix_interconnect::ControlEnvelope::StateReplicationAck(
                                            nervix_interconnect::StateReplicationAck {
                                                placement: materialized.placement().to_remote(),
                                                lineage: revision.lineage,
                                                lsm: revision.lsm,
                                            },
                                        ),
                                    ),
                                )
                                .await
                        {
                            warn!(node_id = %dispatcher.local_node_id(), error = %format_args!("{error:#}"), "failed to acknowledge replicated materialized relay snapshot");
                        }
                    }
                    Ok(None) => {}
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
                        let dispatcher = runtime.inner.remote_dispatcher.load_full();
                        if let Some(dispatcher) = dispatcher
                            && let Err(error) = dispatcher
                                .dispatch(
                                    &primary_node,
                                    Envelope::Control(
                                        nervix_interconnect::ControlEnvelope::StateReplicationAck(
                                            nervix_interconnect::StateReplicationAck {
                                                placement: state.placement.to_remote(),
                                                lineage: snapshot.lineage,
                                                lsm: snapshot.lsm,
                                            },
                                        ),
                                    ),
                                )
                                .await
                        {
                            warn!(node_id = %dispatcher.local_node_id(), error = %format_args!("{error:#}"), "failed to acknowledge replicated branch-aggregated state snapshot");
                        }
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

    pub(in crate::runtime) fn publish_unit_state_assignment(
        &self,
        unit: DomainNodeUnitRef,
        assignment: ScheduledStateAssignment,
    ) {
        self.state_assignment_for_unit(&unit)
            .store(Some(StdArc::new(assignment)));
        self.announce_state_assignments();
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
    pub(crate) fn install_checkpoint_lineages(
        &self,
        lineages: &std::collections::BTreeMap<DomainNodeUnitRef, CheckpointLineage>,
        revision_plan: &PlannedClusterRevision,
        local_node_id: &ClusterNodeName,
    ) {
        // Only a continuing local owner may carry its live state into the new history. The run of a
        // former owner goes on in its own history until it has stopped, so nothing it still
        // captures or saves is stamped with the new owner's.
        let locally_continued = self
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
                let desired = revision_plan
                    .domains
                    .get(&unit.entity.domain)?
                    .revision
                    .nodes
                    .get(&unit.entity.node)?
                    .units
                    .get(&unit.unit)?;
                let new_owner = desired.primary_node.as_ref() == Some(local_node_id)
                    || (desired.primary_node.is_none()
                        && desired.assigned_nodes.contains(local_node_id));
                (old_owner && new_owner).then(|| unit.clone())
            })
            .collect::<std::collections::BTreeSet<_>>();
        let continuing_lineages = locally_continued
            .iter()
            .filter_map(|unit| lineages.get(unit).map(|lineage| (unit.clone(), *lineage)))
            .collect::<std::collections::BTreeMap<_, _>>();
        // The assignments of the units that continue go first. An owner offers a checkpoint only in
        // the history its assignment names, and drops an offer made in another one. So whatever
        // reads the later history from a placement below finds the assignment in it.
        let mut changed = false;
        for unit in &locally_continued {
            let Some(entry) = self.inner.state_identities.get(unit) else {
                continue;
            };
            let Some(current) = entry.value().load_full() else {
                continue;
            };
            let lineage = continuing_lineages[unit];
            if current.checkpoint_lineage == lineage {
                continue;
            }
            let mut assignment = (*current).clone();
            assignment.checkpoint_lineage = lineage;
            entry.value().store(Some(StdArc::new(assignment)));
            changed = true;
        }
        let retired = self
            .inner
            .checkpoint_lineages
            .iter()
            .filter(|entry| !lineages.contains_key(entry.key()))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for unit in retired {
            self.inner.checkpoint_lineages.remove(&unit);
        }
        for (unit, lineage) in lineages {
            let run = if locally_continued.contains(unit) {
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
        self.inner
            .state_replication_routing
            .set_checkpoint_lineages(&continuing_lineages);
        if changed {
            self.announce_state_assignments();
        }
        self.continue_held_lifecycles(&continuing_lineages);
    }

    /// The announcements of every change of a state assignment this node published.
    pub(in crate::runtime) fn state_assignment_publications(&self) -> watch::Receiver<u64> {
        self.inner.state_assignment_publications.subscribe()
    }

    pub(in crate::runtime) fn install_state_identities(&self, revision: &ExecutionRevision) {
        self.install_state_identities_from_nodes(&revision.domain, revision.nodes.values());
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
        for (unit, execution) in &scheduled.units {
            self.publish_scheduled_unit_identity(
                &revision.domain,
                start_version,
                scheduled,
                *unit,
                execution,
            );
        }
        self.say_ready_where_declined();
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
            self.publish_scheduled_unit_identity(
                &revision.domain,
                self.identity_start_version(&revision.domain),
                node,
                unit,
                execution,
            );
        }
    }

    fn install_state_identities_from_nodes<'a>(
        &self,
        domain: &DomainName,
        nodes: impl Iterator<Item = &'a ExecutionNode>,
    ) {
        let start_version = self.identity_start_version(domain);
        let mut scheduled = HashSet::default();
        for node in nodes {
            for (unit, execution) in &node.units {
                let key = self.publish_scheduled_unit_identity(
                    domain,
                    start_version,
                    node,
                    *unit,
                    execution,
                );
                scheduled.insert(key);
            }
        }
        self.retain_state_identities(domain, &scheduled);
        // A replica that declined an owner's offers before it installed the schedule naming that
        // owner can take them now.
        self.say_ready_where_declined();
    }

    /// The start of `domain` that qualifies the identity of its materialized relay state: the
    /// installed start, or the first one before any is installed.
    fn identity_start_version(&self, domain: &DomainName) -> u64 {
        match self.inner.domains.get(domain) {
            Some(state) => state.start_version,
            None => 0,
        }
    }

    /// Publishes the identity and checkpoint owners the schedule gives `unit` of `node`, and
    /// returns the unit.
    fn publish_scheduled_unit_identity(
        &self,
        domain: &DomainName,
        start_version: u64,
        node: &ExecutionNode,
        unit: Unit,
        execution: &ExecutionUnit,
    ) -> DomainNodeUnitRef {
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
        let checkpoint_lineage = match self.inner.checkpoint_lineages.get(&key) {
            Some(histories) => histories.of(UnitHistory::CommittedOwner).current(),
            None => CheckpointLineage::new(0),
        };
        self.publish_unit_state_assignment(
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
        key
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
        self.install_state_identities_from_nodes(scheduled.domain(), nodes.iter());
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
        let dropped = !stale.is_empty();
        for key in stale {
            if let Some(slot) = self.inner.state_identities.get(&key) {
                slot.store(None);
            }
            self.inner.state_identities.remove(&key);
            self.inner.state_replication_routing.withdraw_unit(&key);
        }
        if dropped {
            self.announce_state_assignments();
        }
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
        match self.inner.checkpoint_lineages.get(node) {
            Some(histories) => histories.of(history).clone(),
            None => fallback.into(),
        }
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
            Some(histories) => histories.of(UnitHistory::LocalRun).current() == lineage,
            None => true,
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
                let branch = branch_key.as_ref().map(BranchKey::fingerprint);
                let Some(state) = assignment.identity.state_of(state, branch.as_ref()) else {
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
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let stale_deduplicators = self
            .inner
            .replicated_deduplicator_states
            .iter()
            .filter_map(|entry| {
                let placement = entry.key();
                (&placement.domain == domain && !self.runtime_state_placement_is_current(placement))
                    .then(|| placement.clone())
            })
            .collect::<Vec<_>>();
        for placement in stale_deduplicators {
            self.inner.replicated_deduplicator_states.remove(&placement);
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let stale_materialized = self
            .inner
            .replicated_materialized_stream_states
            .iter()
            .filter_map(|entry| {
                let placement = entry.key();
                (&placement.domain == domain && !self.runtime_state_placement_is_current(placement))
                    .then(|| placement.clone())
            })
            .collect::<Vec<_>>();
        for placement in stale_materialized {
            self.inner
                .replicated_materialized_stream_states
                .remove(&placement);
        }
        // Every unit this revision places here took what was prepared for it. What is left was
        // prepared by an application that failed, for a unit this one places elsewhere.
        self.inner
            .restored_materialized_stream_states
            .retain(|placement, _| &placement.domain != domain || placement.branch_key.is_some());
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let stale_windows = self
            .inner
            .replicated_window_processor_states
            .iter()
            .filter_map(|entry| {
                let placement = entry.key();
                (&placement.domain == domain && !self.runtime_state_placement_is_current(placement))
                    .then(|| placement.clone())
            })
            .collect::<Vec<_>>();
        for placement in stale_windows {
            self.inner
                .replicated_window_processor_states
                .remove(&placement);
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let stale_wasm = self
            .inner
            .replicated_wasm_processor_states
            .iter()
            .filter_map(|entry| {
                let placement = entry.key();
                (&placement.domain == domain && !self.runtime_state_placement_is_current(placement))
                    .then(|| placement.clone())
            })
            .collect::<Vec<_>>();
        for placement in stale_wasm {
            self.inner
                .replicated_wasm_processor_states
                .remove(&placement);
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let stale_offsets = self
            .inner
            .replicated_kafka_offset_states
            .iter()
            .filter_map(|entry| {
                let placement = entry.key();
                (&placement.domain == domain && !self.runtime_state_placement_is_current(placement))
                    .then(|| placement.clone())
            })
            .collect::<Vec<_>>();
        for placement in stale_offsets {
            self.inner.replicated_kafka_offset_states.remove(&placement);
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let stale_aggregates = self
            .inner
            .replicated_branch_aggregated_states
            .iter()
            .filter_map(|entry| {
                let placement = entry.key();
                (&placement.domain == domain && !self.runtime_state_placement_is_current(placement))
                    .then(|| placement.clone())
            })
            .collect::<Vec<_>>();
        for placement in stale_aggregates {
            self.inner
                .replicated_branch_aggregated_states
                .remove(&placement);
        }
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
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let deduplicator_placements = self
            .inner
            .replicated_deduplicator_states
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|placement| &placement.domain == domain)
            .collect::<Vec<_>>();
        for placement in deduplicator_placements {
            self.inner.replicated_deduplicator_states.remove(&placement);
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let kafka_offset_placements = self
            .inner
            .replicated_kafka_offset_states
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|placement| &placement.domain == domain)
            .collect::<Vec<_>>();
        for placement in kafka_offset_placements {
            self.inner.replicated_kafka_offset_states.remove(&placement);
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let materialized_placements = self
            .inner
            .replicated_materialized_stream_states
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|placement| &placement.domain == domain)
            .collect::<Vec<_>>();
        for placement in materialized_placements {
            self.inner
                .replicated_materialized_stream_states
                .remove(&placement);
        }
        self.inner
            .restored_materialized_stream_states
            .retain(|placement, _| &placement.domain != domain);
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let window_placements = self
            .inner
            .replicated_window_processor_states
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|placement| &placement.domain == domain)
            .collect::<Vec<_>>();
        for placement in window_placements {
            self.inner
                .replicated_window_processor_states
                .remove(&placement);
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let wasm_placements = self
            .inner
            .replicated_wasm_processor_states
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|placement| &placement.domain == domain)
            .collect::<Vec<_>>();
        for placement in wasm_placements {
            self.inner
                .replicated_wasm_processor_states
                .remove(&placement);
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let aggregated_placements = self
            .inner
            .replicated_branch_aggregated_states
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|placement| &placement.domain == domain)
            .collect::<Vec<_>>();
        for placement in aggregated_placements {
            self.inner
                .replicated_branch_aggregated_states
                .remove(&placement);
        }
        self.inner
            .replicated_branch_lifecycles
            .retain(|placement, _| &placement.domain != domain);
        self.inner
            .passive_runtime_state_snapshots
            .retain(|placement, _| &placement.domain != domain);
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
