//! The leader's maintenance: noticing this node's leadership, synchronizing the registry with the
//! committed schedule, and, on the leader, resuming interrupted commands and commits and expiring
//! what is due.
//!
//! Layer: control plane.
//! - **Owns.** The leader maintenance loop, the inputs it waits on, the work a pass keeps between
//!   passes (running, waiting for new inputs, parked for the tenure), the due instant it sleeps
//!   until, and ending the node when resumed work finds a broken invariant.
//! - **Depends on.** The consensus observer and its write readiness, the registry, and the
//!   transaction, command-execution and restore archive owners.
//! - **Must not know.** Wire protocols, client sessions or data-plane execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeSet, future::Future, pin::Pin, time::Duration};

use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::WritableTenure;
use nervix_models::{CommandExecutionReference, Timestamp};
use nervix_primitives::{
    sync::{CancellationToken, watch},
    task::Cancelled,
    time::{Instant, sleep, sleep_until},
};
use tracing::{error, warn};

use super::failure::{FatalCause, StepFailure};
use crate::{
    application::{
        domain_clock::current_timestamp,
        session_service::SessionServiceImpl,
        shutdown::{self, ShutdownCoordinator},
    },
    metrics::MaintenanceLoop,
};

/// One piece of the leader's maintenance that runs, waits or fails on its own.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::application) enum LeaderWork {
    /// Resuming a command execution a previous attempt left applying.
    Command(CommandExecutionReference),
    /// Recovering a transaction whose commit is in progress.
    Recovery(String),
    /// Expiring an open transaction past its inactivity deadline.
    Expiry(String),
    /// Removing aged transaction tombstones.
    Tombstones,
    /// Reclaiming aged command execution history.
    History,
    /// Committing the cluster's first continuation secret.
    ContinuationSecret,
}

/// What kind of work the leader's maintenance resumed, as a fatal stop names it. The work itself,
/// such as the command or the transaction, is logged before the node ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(in crate::application) enum LeaderWorkKind {
    #[strum(serialize = "a resumed command")]
    Command,
    #[strum(serialize = "a resumed commit")]
    Recovery,
    #[strum(serialize = "an idle transaction's expiry")]
    Expiry,
    #[strum(serialize = "the removal of transaction tombstones")]
    Tombstones,
    #[strum(serialize = "the reclaim of command history")]
    History,
    #[strum(serialize = "the cluster's first continuation secret")]
    ContinuationSecret,
}

impl LeaderWork {
    fn kind(&self) -> LeaderWorkKind {
        match self {
            Self::Command(_) => LeaderWorkKind::Command,
            Self::Recovery(_) => LeaderWorkKind::Recovery,
            Self::Expiry(_) => LeaderWorkKind::Expiry,
            Self::Tombstones => LeaderWorkKind::Tombstones,
            Self::History => LeaderWorkKind::History,
            Self::ContinuationSecret => LeaderWorkKind::ContinuationSecret,
        }
    }
}

/// A failure that holds every write of the pass until consensus can take one again.
#[derive(Debug, Clone)]
enum WriteHold {
    /// This node leads but has no confirmed lease to write under.
    Writable,
    /// Consensus refused a write attempted under `attempted_under` in `term`.
    Refused {
        term: u64,
        attempted_under: Option<WritableTenure>,
    },
    /// The retained log has no room for a write.
    LogRoom,
}

/// How a child task's work ended: settled, or the failure that ended it.
pub(in crate::application) struct ChildEnd {
    work: LeaderWork,
    /// The leadership generation the child was started in.
    generation: u64,
    attempted_under: WritableTenure,
    failure: Option<StepFailure>,
}

type Child = Pin<Box<dyn Future<Output = ChildEnd> + Send>>;

/// What the leader's maintenance keeps between passes.
#[derive(Default)]
struct LeaderState {
    /// The leadership this node last observed: `Some(term)` while it leads, `None` while it
    /// follows. Unset until the first observation.
    observed: Option<Option<u64>>,
    /// Counts the leadership changes observed, so a child started under an earlier leadership
    /// leaves no failure behind for a later one.
    generation: u64,
    /// Whether the registry matches the committed schedule since leadership last changed.
    synchronized: bool,
    /// Whether a failed registry synchronization owes its declared retry.
    sync_retry_owed: bool,
    /// Work a child task runs now.
    running: BTreeSet<LeaderWork>,
    /// Work that failed and waits for a new input before it runs again.
    awaiting_inputs: BTreeSet<LeaderWork>,
    /// Work whose failure no retry of this tenure can clear.
    parked: BTreeSet<LeaderWork>,
    /// The node's shutdown owner, which a broken invariant ends the process through. A test that
    /// drives a pass without a node has none, and parks the work instead.
    shutdown: Option<ShutdownCoordinator>,
    /// A failure that holds every write until it clears.
    hold: Option<WriteHold>,
}

impl LeaderState {
    /// Records the leadership this node observes now, and whether it changed. A change ends what
    /// the previous tenure kept, so the new one starts from the committed state alone.
    fn observe(&mut self, leads: Option<u64>) -> bool {
        if self.observed == Some(leads) {
            return false;
        }
        self.observed = Some(leads);
        // The count only tells leaderships apart.
        self.generation = self
            .generation
            .checked_add(1)
            .assured("the process cannot observe u64::MAX leadership changes");
        self.synchronized = false;
        self.sync_retry_owed = false;
        self.awaiting_inputs.clear();
        self.parked.clear();
        self.hold = None;
        true
    }

    /// A new input arrived: work that waited for one may run again.
    fn inputs_changed(&mut self) {
        self.awaiting_inputs.clear();
    }

    fn may_start(&self, work: &LeaderWork) -> bool {
        !self.running.contains(work)
            && !self.awaiting_inputs.contains(work)
            && !self.parked.contains(work)
    }

    fn child_ended(&mut self, end: ChildEnd) {
        self.running.remove(&end.work);
        // A later leadership starts from the committed state alone.
        if end.generation != self.generation {
            return;
        }
        let Some(failure) = end.failure else {
            return;
        };
        self.record_failure(end.work, failure, Some(end.attempted_under));
    }

    /// Keeps `work` from running again until what can clear `failure` happens.
    fn record_failure(
        &mut self,
        work: LeaderWork,
        failure: StepFailure,
        attempted_under: Option<WritableTenure>,
    ) {
        match failure {
            StepFailure::Refused { term } => {
                self.awaiting_inputs.insert(work);
                self.hold = Some(WriteHold::Refused {
                    term,
                    attempted_under,
                });
            }
            StepFailure::LogRoom => {
                self.awaiting_inputs.insert(work);
                self.hold = Some(WriteHold::LogRoom);
            }
            StepFailure::RegistrySync => {
                self.awaiting_inputs.insert(work);
                self.sync_retry_owed = true;
            }
            // Consensus refused this node as leader. While it still observes itself leading, the
            // refusal is its lease: it writes again once consensus confirms the lease in its term,
            // and a tenure that ended instead shows as a leadership change.
            StepFailure::Leadership => {
                self.awaiting_inputs.insert(work);
                if let Some(Some(term)) = self.observed {
                    self.hold = Some(WriteHold::Refused {
                        term,
                        attempted_under,
                    });
                }
            }
            StepFailure::Inputs => {
                self.awaiting_inputs.insert(work);
            }
            // The step spent its own operation budget, so the next pass starts it again.
            StepFailure::Again => {}
            StepFailure::Fatal(FatalCause::BrokenInvariant) => {
                // Nervix broke one of its own invariants on this work: nothing it does next can
                // be trusted, so the node ends at once. The next leader resumes the same work.
                error!(
                    ?work,
                    "the leader's resumed work found a broken invariant; ending this node"
                );
                if let Some(shutdown) = &self.shutdown {
                    shutdown.require_immediate_fatal_exit(shutdown::FatalCause::BrokenInvariant(
                        work.kind(),
                    ));
                }
                self.parked.insert(work);
            }
            StepFailure::Fatal(FatalCause::Storage) => {
                self.parked.insert(work);
            }
        }
    }
}

/// One pass of the leader's maintenance: the tenure it writes under, the work it starts and the
/// earliest instant something it read becomes due.
pub(in crate::application) struct LeaderPass<'a> {
    state: &'a mut LeaderState,
    children: &'a mut FuturesUnordered<Child>,
    writable: WritableTenure,
    due: Option<Timestamp>,
}

impl LeaderPass<'_> {
    /// Whether `work` may start now: it is not running, not waiting for an input and not parked.
    pub(in crate::application) fn may_start(&self, work: &LeaderWork) -> bool {
        self.state.may_start(work)
    }

    /// Whether a failed write holds every further write of this pass.
    pub(in crate::application) fn holds_writes(&self) -> bool {
        self.state.hold.is_some()
    }

    /// Starts `work` as a child task of the service. Its end is an input of the loop, which
    /// records the failure it reports, if any.
    pub(in crate::application) fn spawn(
        &mut self,
        service: &SessionServiceImpl,
        work: LeaderWork,
        task: impl Future<Output = Option<StepFailure>> + Send + 'static,
    ) {
        let handle = service.inner.service_tasks.spawn(task);
        let attempted_under = self.writable.clone();
        let generation = self.state.generation;
        let ended = work.clone();
        self.state.running.insert(work);
        self.children.push(Box::pin(async move {
            // A task's panic ends the process: its join re-raises it where nothing did.
            let failure = match handle.await {
                Ok(Some(failure)) => failure,
                // The node began turning off; nothing waits for this work any more.
                Ok(None) | Err(Cancelled) => None,
            };
            ChildEnd {
                work: ended,
                generation,
                attempted_under,
                failure,
            }
        }));
    }

    /// Records that `work` failed with `failure`, which the caller reported. Returns whether every
    /// further write of the pass is held.
    pub(in crate::application) fn failed(
        &mut self,
        work: LeaderWork,
        failure: StepFailure,
    ) -> bool {
        let attempted_under = Some(self.writable.clone());
        self.state.record_failure(work, failure, attempted_under);
        matches!(failure, StepFailure::Leadership) || self.holds_writes()
    }

    /// Wakes the loop no later than `at`.
    pub(in crate::application) fn due_at(&mut self, at: Timestamp) {
        self.due = Some(match self.due {
            Some(earlier) => earlier.min(at),
            None => at,
        });
    }
}

/// The committed inputs a leader's pass reads: committed transactions, command executions and
/// cluster parameters, and the restore archives this node holds. The pass marks them seen before it
/// reads, and the wait after it ends at the first change since: a change during the pass costs one
/// more pass, and a burst of changes costs one.
pub(in crate::application) struct PassInputs {
    revisions: Vec<watch::Receiver<u64>>,
}

impl PassInputs {
    /// Inputs subscribed before the first pass reads any of them.
    pub(in crate::application) fn new(revisions: Vec<watch::Receiver<u64>>) -> Self {
        Self { revisions }
    }

    /// Marks every input seen: the pass that reads next includes every change made up to here.
    pub(in crate::application) fn mark_seen(&mut self) {
        for revision in &mut self.revisions {
            revision.mark_unchanged();
        }
    }

    /// Resolves at the first change of any input since they were last marked seen.
    pub(in crate::application) async fn changed(&mut self) {
        let changes = self
            .revisions
            .iter_mut()
            .map(|revision| Box::pin(revision.changed()));
        let (changed, _, _) = futures_util::future::select_all(changes).await;
        changed.assured("every committed input's owner lives as long as the node");
    }
}

/// Runs the leader's maintenance on this node until `shutdown`. Every node runs it: a follower
/// notices its leadership changing and keeps the registry synchronized; the leader also resumes
/// and expires the committed work that needs it.
pub(in crate::application) async fn run_leader_maintenance(
    service: SessionServiceImpl,
    shutdown: CancellationToken,
    stop: ShutdownCoordinator,
    sync_retry: Duration,
) {
    let consensus = &service.inner.consensus;
    let local = consensus.local_node_id().clone();
    // Subscribe to every input before the first read of any of them.
    let mut topology = consensus.subscribe_topology();
    let mut schedule = consensus.subscribe_schedule();
    let mut committed = PassInputs::new(vec![
        consensus.subscribe_transactions(),
        consensus.subscribe_command_executions(),
        consensus.subscribe_cluster_parameters(),
        service.inner.restore_archives.subscribe_additions(),
    ]);
    let mut progress = service.inner.application_progress.subscribe_local();
    let mut state = LeaderState {
        shutdown: Some(stop),
        ..LeaderState::default()
    };
    let mut children = FuturesUnordered::<Child>::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        if shutdown.is_cancelled() {
            break;
        }
        let leads = match topology.leader_tenure() {
            Some(tenure) if tenure.leader_id() == &local => Some(tenure.term()),
            _ => None,
        };
        if state.observe(leads) {
            // Only the leader routes transaction commands, and only for its own tenure.
            service.inner.transaction_bindings.clear();
        }
        if !state.synchronized {
            service
                .synchronize_registry(&mut state, leads.is_some())
                .await;
        }
        service
            .inner
            .runtime
            .metrics()
            .record_maintenance_pass(MaintenanceLoop::Leader);
        let mut due = None;
        if leads.is_some() && state.synchronized && state.hold.is_none() {
            // Everything the pass reads next includes every change up to here.
            committed.mark_seen();
            due = service
                .leader_maintenance_pass(&mut state, &mut children)
                .await;
        }
        let leading = leads.is_some() && state.synchronized;
        let hold = state.hold.clone();
        nervix_primitives::select! {
            _ = shutdown.cancelled() => break,
            open = topology.changed() => {
                if !open {
                    break;
                }
                state.inputs_changed();
            }
            changed = schedule.changed() => {
                changed.assured("the consensus store keeps its schedule sender for its lifetime");
                state.inputs_changed();
            }
            () = committed.changed(), if leading => state.inputs_changed(),
            changed = progress.changed(), if leading => {
                changed.assured("the local application progress record lives as long as the node");
                state.inputs_changed();
            }
            Some(end) = children.next() => state.child_ended(end),
            () = until_due(due), if leading => {}
            () = sync_retry_elapsed(sync_retry), if state.sync_retry_owed => {
                state.sync_retry_owed = false;
                state.inputs_changed();
            }
            () = service.hold_cleared(hold), if state.hold.is_some() => {
                state.hold = None;
                state.inputs_changed();
            }
        }
    }
}

/// Sleeps until `due`, a wall-clock instant some committed record names, or forever without one.
/// An earlier wake reads the records again, and a clock that moved only changes when that is.
async fn until_due(due: Option<Timestamp>) {
    let Some(due) = due else {
        return std::future::pending().await;
    };
    let now = current_timestamp();
    let remaining = due
        .as_datetime()
        .signed_duration_since(now.as_datetime())
        .to_std()
        .unwrap_or(Duration::ZERO);
    nervix_primitives::declare_timer!(
        deadline,
        "Wakes the leader's maintenance at the instant the earliest idle transaction, tombstone, \
         command history entry or restore archive retry window becomes due",
        sleep_until(Instant::now() + remaining)
    )
    .await;
}

/// The declared retry of a failed registry synchronization, armed only while one is owed.
async fn sync_retry_elapsed(retry: Duration) {
    nervix_primitives::declare_timer!(
        retry,
        "Synchronizes the registry with the committed schedule again after a synchronization \
         failed, a local failure nothing announces",
        setting = "control-plane-leadership-sync-retry" => sleep(retry)
    )
    .await;
}

impl SessionServiceImpl {
    /// Synchronizes the registry with the committed schedule after leadership changed. A failure
    /// owes the declared retry, and a newly committed schedule also tries again.
    async fn synchronize_registry(&self, state: &mut LeaderState, is_leader: bool) {
        let schedule = self.inner.consensus.current_schedule().await;
        match self.inner.registry.synchronize_cluster_schedule(&schedule) {
            Ok(()) => {
                state.synchronized = true;
                state.sync_retry_owed = false;
            }
            Err(error) => {
                warn!(
                    is_leader,
                    error = %format_args!("{error:#}"),
                    "failed to synchronize registry after leadership state change"
                );
                state.sync_retry_owed = true;
            }
        }
    }

    /// One pass of the leader's maintenance, returning the earliest instant something it read
    /// becomes due. A leader without a confirmed lease writes nothing and waits for one.
    async fn leader_maintenance_pass(
        &self,
        state: &mut LeaderState,
        children: &mut FuturesUnordered<Child>,
    ) -> Option<Timestamp> {
        let Some(writable) = self.inner.consensus.current_writable_tenure() else {
            state.hold = Some(WriteHold::Writable);
            return None;
        };
        let mut pass = LeaderPass {
            state,
            children,
            writable,
            due: None,
        };
        // One instant for the whole pass, so every due decision in it reads the same time.
        let now = current_timestamp();
        self.leader_pass_steps(&mut pass, now).await;
        pass.due
    }

    /// The steps of one pass, in order: a step that finds every write held starts nothing more.
    async fn leader_pass_steps(&self, pass: &mut LeaderPass<'_>, now: Timestamp) {
        self.resume_applying_commands(pass, now).await;
        if !pass.holds_writes() {
            self.maintain_transactions(pass, now).await;
        }
        if !pass.holds_writes() {
            self.seed_continuation_secret(pass);
        }
    }

    /// Resolves once the failure that holds the writes clears: a confirmed lease or room in the
    /// retained log. A tenure that ends instead is the loop's topology input, so a refusal of the
    /// wait itself leaves this pending.
    async fn hold_cleared(&self, hold: Option<WriteHold>) {
        let consensus = &self.inner.consensus;
        let cleared = match hold {
            None => false,
            Some(WriteHold::Writable) => consensus.wait_for_writable_tenure().await.is_ok(),
            Some(WriteHold::Refused {
                term,
                attempted_under,
            }) => consensus
                .wait_for_write_after_refusal(term, attempted_under.as_ref())
                .await
                .is_ok(),
            Some(WriteHold::LogRoom) => {
                consensus.wait_for_log_room().await;
                true
            }
        };
        if !cleared {
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
impl SessionServiceImpl {
    /// Runs one leader maintenance pass at `now` and waits for every child task it starts: a test
    /// drives the work of a pass without the loop that waits between passes. Returns the instant
    /// the pass would wake at next.
    pub(in crate::application) async fn run_leader_pass_at(
        &self,
        now: Timestamp,
    ) -> Option<Timestamp> {
        let writable = self
            .inner
            .consensus
            .wait_for_writable_tenure()
            .await
            .assured("a test service leads the cluster it runs");
        let mut state = LeaderState {
            synchronized: true,
            ..LeaderState::default()
        };
        let mut children = FuturesUnordered::<Child>::new();
        let mut pass = LeaderPass {
            state: &mut state,
            children: &mut children,
            writable,
            due: None,
        };
        self.leader_pass_steps(&mut pass, now).await;
        let due = pass.due;
        while let Some(end) = children.next().await {
            state.child_ended(end);
        }
        due
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "leader_shuttle_tests.rs"]
mod shuttle_tests;
