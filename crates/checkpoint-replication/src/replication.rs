//! One placement's replication, as this node takes part in it.

use std::{
    collections::{BTreeMap, BTreeSet},
    pin::pin,
};

use nervix_models::{
    CheckpointLineage, CheckpointRevision, ClusterNodeIncarnation, ClusterNodeName,
};
use nervix_primitives::sync::{
    Arc, Notify,
    blocking::{Mutex, MutexGuard},
};

use crate::ReplicaProgress;

#[cfg(kani)]
mod kani_proofs;

/// The replication of one runtime-state placement's checkpoints, as this node takes part in it.
///
/// As the placement's owner, this node records what each replica reported holding and whether
/// each replica said it can take an offer, and offers its newest checkpoint to each replica that
/// can take it and does not hold it yet through one [`Announcer`] per replica, so an unreachable
/// replica never holds up offers to another. Nothing offers a revision again on a timer: a replica
/// that could not take an offer says so, and says when it can again, which offers it the newest
/// checkpoint then. As a replica, this node wakes the task that keeps its copy current when the
/// owner announces a newer checkpoint.
///
/// The state this replicates holds it for as long as that state lives. Dropping it retires the
/// replication: nothing is offered any more, and every running announcer's end signal wakes and
/// its next step finishes.
#[derive(Debug)]
pub struct CheckpointReplication {
    shared: Arc<Shared>,
}

/// What the replicated state shares with each announcer offering its checkpoint.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "placement checkpoint replication",
        bound = "one synchronous progress or announcement transition; the guard never crosses \
                 await",
        reason = "the placement retains its progress and announcement owner"
    )
)]
struct Shared {
    /// The announcements, the replicas' progress and what each replica said and was offered change
    /// together, under a lock that belongs to this one placement and is never held across an
    /// await.
    state: Mutex<ReplicationState>,
    /// Signals every report that raised a replica's progress.
    progressed: Notify,
    /// Signals the owner's announcement of a newer checkpoint to the replica task that keeps this
    /// node's copy current. One that arrives while that task is busy is kept as its permit.
    announced: Notify,
    /// Signals every running announcer when a later owner history begins or the replicated state
    /// goes away.
    ended: Notify,
}

#[derive(Debug, Default)]
struct ReplicationState {
    lineage: Option<CheckpointLineage>,
    /// True once the replicated state goes away, so nothing is offered any more.
    retired: bool,
    /// True once an [`AnnouncerEnd`] handle was created for the current history, so `set_lineage`
    /// and `Drop` wake waiting observers even if all announcers already finished.
    has_end_observer: bool,
    progress: ReplicaProgress,
    /// The newest revision the owner offered in its current history, which a replica that says it
    /// can take offers again or joins the schedule later is offered.
    newest: Option<u64>,
    /// Replicas that currently have an active [`Announcer`] offering to them or waiting for their
    /// return. At most one announcer runs per replica at a time.
    offering: BTreeSet<ClusterNodeName>,
    /// What each replica said about taking offers and was offered, one entry for every replica
    /// that said anything or was offered anything. A replica without an entry can take offers and
    /// was offered nothing.
    replicas: BTreeMap<ClusterNodeName, ReplicaOffers>,
}

/// What one replica said about taking offers, and the newest revision it was offered since.
#[derive(Debug, Clone, Copy, Default)]
struct ReplicaOffers {
    /// The replica's newest switch between taking offers and not, or nothing before it said either.
    said: Option<SaidReadiness>,
    /// The newest revision offered to the replica since it last said it can take offers.
    offered: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
struct SaidReadiness {
    switch: ReadinessSwitch,
    ready: bool,
}

/// One switch a replica made between taking offers and not: the run of the replica's node that
/// made it and the number that run gave it. A run numbers its switches in the order it makes them,
/// so the newer of two switches of one run is the one with the higher number.
///
/// Of two switches of different runs, the one that arrives later is the newer one. A node's next
/// run is let in only once the connection of the run before is gone, so everything a run said
/// arrives before the first word of the next one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadinessSwitch {
    pub incarnation: ClusterNodeIncarnation,
    pub counter: u64,
}

impl ReadinessSwitch {
    /// Whether this switch replaces `said`, the switch the owner recorded last.
    fn supersedes(self, said: Option<SaidReadiness>) -> bool {
        let Some(said) = said else {
            return true;
        };
        self.incarnation != said.switch.incarnation || self.counter > said.switch.counter
    }
}

impl ReplicaOffers {
    fn is_ready(&self) -> bool {
        match self.said {
            Some(said) => said.ready,
            None => true,
        }
    }

    fn was_offered(&self, revision: u64) -> bool {
        self.offered.is_some_and(|offered| offered >= revision)
    }

    /// Hear the replica say, with `switch`, that it takes offers again. Whether that counts: a
    /// switch its run made before the one recorded does not.
    fn hears_ready(&mut self, switch: ReadinessSwitch) -> bool {
        if !switch.supersedes(self.said) {
            return false;
        }
        self.said = Some(SaidReadiness {
            switch,
            ready: true,
        });
        self.offered = None;
        true
    }

    /// Hear the replica say, with `switch`, that it cannot take offers, while the member list names
    /// `live` as the replica's run.
    ///
    /// It counts only when that run said it. An earlier run may have ended before it could take it
    /// back, and nothing would then. Not to count a refusal costs offers the replica refuses, and
    /// it still says when it takes them again.
    fn hears_not_ready(&mut self, switch: ReadinessSwitch, live: Option<ClusterNodeIncarnation>) {
        if live != Some(switch.incarnation) || !switch.supersedes(self.said) {
            return;
        }
        self.said = Some(SaidReadiness {
            switch,
            ready: false,
        });
    }

    /// Forget that the replica refused offers in any other run than `run`, the one the member list
    /// names now. Whether it had.
    ///
    /// That another run takes offers stays on record. It may be the run after this one, whose
    /// answers came before the member list names it, and an older refusal of it can still arrive.
    fn runs(&mut self, run: ClusterNodeIncarnation) -> bool {
        let Some(said) = self.said else {
            return false;
        };
        if said.ready || said.switch.incarnation == run {
            return false;
        }
        self.said = None;
        true
    }
}

impl Shared {
    /// The announcements and progress of this placement, locked for one short change that never
    /// crosses an await.
    fn state(&self) -> MutexGuard<'_, ReplicationState> {
        self.state.lock()
    }
}

impl ReplicationState {
    /// Start an announcer for `replica` at `newest` when this replication is live, `replica` has
    /// no active announcer yet, takes offers, does not hold `newest`, and was not offered `newest`.
    fn start_announcer(
        &mut self,
        replica: &ClusterNodeName,
        newest: u64,
        shared: &Arc<Shared>,
    ) -> Option<Announcer> {
        if self.retired || self.offering.contains(replica) || self.progress.holds(replica, newest) {
            return None;
        }
        let ready_and_unoffered = self
            .replicas
            .get(replica)
            .is_none_or(|offers| offers.is_ready() && !offers.was_offered(newest));
        if !ready_and_unoffered {
            return None;
        }
        self.offering.insert(replica.clone());
        Some(Announcer {
            shared: shared.clone(),
            replica: replica.clone(),
            lineage: self.lineage,
            in_flight: None,
            finished: false,
        })
    }
}

impl CheckpointReplication {
    pub fn new() -> Self {
        Self {
            shared: Arc::new(Shared {
                state: Mutex::new(ReplicationState::default()),
                progressed: Notify::new(),
                announced: Notify::new(),
                ended: Notify::new(),
            }),
        }
    }

    /// Go on in the committed owner history `lineage`.
    ///
    /// A later history has no progress or outstanding offers in common with the preceding one, even
    /// if its first local revision is smaller. Any announcer from the preceding history has its end
    /// signal woken and finishes at its next step. An earlier one changes nothing: the
    /// installation of a history and the publication of a state that carries one can reach this in
    /// either order.
    ///
    /// What each replica said about taking offers goes on into the later history. An older switch
    /// can still arrive, and only the newest one on record tells it from a newer one. A replica
    /// that takes offers in the later history, and refused those of the one before, says so itself.
    pub fn set_lineage(&self, lineage: CheckpointLineage) {
        let notify_ended = {
            let mut state = self.shared.state();
            if state.retired {
                return;
            }
            if let Some(current) = state.lineage
                && current >= lineage
            {
                return;
            }
            let notify_ended = state.has_end_observer || !state.offering.is_empty();
            let mut replicas = std::mem::take(&mut state.replicas);
            for offers in replicas.values_mut() {
                offers.offered = None;
            }
            *state = ReplicationState {
                lineage: Some(lineage),
                retired: false,
                has_end_observer: false,
                progress: ReplicaProgress::default(),
                newest: None,
                offering: BTreeSet::new(),
                replicas,
            };
            notify_ended
        };
        if notify_ended {
            self.shared.ended.notify_waiters();
        }
        self.shared.progressed.notify_waiters();
        self.shared.announced.notify_one();
    }

    /// Go on in the committed owner history `lineage` with the same state, offering its newest
    /// revision once more in the later history to each ready replica in `replicas`.
    ///
    /// Progress and earlier offers belong to the history before, so they are cleared; what each
    /// replica said about taking offers stays, as in [`Self::set_lineage`]. Any announcer from the
    /// preceding history has its end signal woken and finishes at its next step. The newest
    /// revision stays on record — raised to `revision` when the state holds a newer one than it
    /// last offered — so a replica that says it can take offers again after the change is offered
    /// it in the later history, and one independent [`Announcer`] per ready replica is returned
    /// when there is a revision to offer.
    ///
    /// An earlier or equal history, or a retired replication, changes nothing.
    #[must_use = "announcers that nothing drives offer nothing"]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and owner history",
            bound = "one synchronous history transition; no state guard crosses a wait"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies one synchronous read of its published assignment"
        )
    )]
    pub fn continue_lineage(
        &self,
        lineage: CheckpointLineage,
        revision: Option<u64>,
        replicas: impl FnOnce() -> BTreeSet<ClusterNodeName>,
    ) -> Vec<Announcer> {
        let (notify_ended, announcers) = {
            let mut state = self.shared.state();
            if state.retired {
                return Vec::new();
            }
            if let Some(current) = state.lineage
                && current >= lineage
            {
                return Vec::new();
            }
            let notify_ended = state.has_end_observer || !state.offering.is_empty();
            let newest = match (state.newest, revision) {
                (Some(offered), Some(held)) => Some(offered.max(held)),
                (Some(offered), None) => Some(offered),
                (None, Some(held)) => Some(held),
                (None, None) => None,
            };
            let mut replica_offers = std::mem::take(&mut state.replicas);
            for offers in replica_offers.values_mut() {
                offers.offered = None;
            }
            *state = ReplicationState {
                lineage: Some(lineage),
                retired: false,
                has_end_observer: false,
                progress: ReplicaProgress::default(),
                newest,
                offering: BTreeSet::new(),
                replicas: replica_offers,
            };
            let mut announcers = Vec::new();
            if let Some(newest) = newest {
                let assigned = replicas();
                for replica in state.progress.awaiting(&assigned, newest) {
                    if let Some(announcer) = state.start_announcer(&replica, newest, &self.shared) {
                        announcers.push(announcer);
                    }
                }
            }
            (notify_ended, announcers)
        };
        if notify_ended {
            self.shared.ended.notify_waiters();
        }
        self.shared.progressed.notify_waiters();
        self.shared.announced.notify_one();
        announcers
    }

    /// Accept a replica report only for the history this owner currently publishes. The line
    /// check and progress update share one guard, so a late report cannot cross a line reset.
    pub fn record_in_line(&self, replica: &ClusterNodeName, revision: CheckpointRevision) {
        let mut state = self.shared.state();
        if state.lineage != Some(revision.lineage) {
            return;
        }
        let raised = state.progress.record(replica, revision.lsm);
        drop(state);
        if raised {
            self.shared.progressed.notify_waiters();
        }
    }

    /// Offer `revision` to the placement's current `replicas`, starting one independent
    /// [`Announcer`] for each ready, lagging replica that does not already have an announcer
    /// running.
    ///
    /// `replicas` runs under this placement's lock, so a concurrent schedule adding a replica
    /// either is seen here or finds `newest` already updated when it calls [`Self::offer_again`].
    /// A replica whose announcer is already running picks up the newer revision at its next step.
    /// A retired replication offers nothing.
    #[must_use = "announcers that nothing drives offer nothing"]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous progress transition; no state guard crosses a wait"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies one synchronous read of its published assignment"
        )
    )]
    pub fn offer(
        &self,
        revision: u64,
        replicas: impl FnOnce() -> BTreeSet<ClusterNodeName>,
    ) -> Vec<Announcer> {
        let mut state = self.shared.state();
        if state.retired {
            return Vec::new();
        }
        let newest = match state.newest {
            Some(newest) => newest.max(revision),
            None => revision,
        };
        state.newest = Some(newest);
        let assigned = replicas();
        let mut started = Vec::new();
        for replica in state.progress.awaiting(&assigned, newest) {
            if let Some(announcer) = state.start_announcer(&replica, newest, &self.shared) {
                started.push(announcer);
            }
        }
        started
    }

    /// Record that `replica` said, with `switch`, that it can take offers again. Whether that
    /// counts: a switch its run made before the one recorded changes nothing. The caller then
    /// offers it the newest revision again ([`Self::offer_again`]), even when it was offered that
    /// revision before: it says so because it could not take that one.
    #[must_use = "a replica that takes offers again was not offered what is newest now"]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and replica",
            bound = "one synchronous readiness transition; no state guard crosses a wait"
        )
    )]
    pub fn replica_ready(&self, replica: &ClusterNodeName, switch: ReadinessSwitch) -> bool {
        let mut state = self.shared.state();
        let offers = state.replicas.entry(replica.clone()).or_default();
        offers.hears_ready(switch)
    }

    /// Offer `replica` the newest revision again, and return its announcer when none runs for it:
    /// it says it takes offers again, its refusal ended with the run that made it, or the schedule
    /// names it a replica anew. A replica that said it cannot take offers or already holds the
    /// newest revision is offered nothing.
    #[must_use = "an announcer that nothing drives offers nothing"]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and replica",
            bound = "one synchronous offer transition; no state guard crosses a wait"
        )
    )]
    pub fn offer_again(&self, replica: &ClusterNodeName) -> Option<Announcer> {
        let mut state = self.shared.state();
        if state.retired {
            return None;
        }
        if let Some(offers) = state.replicas.get_mut(replica) {
            offers.offered = None;
        }
        let newest = state.newest?;
        state.start_announcer(replica, newest, &self.shared)
    }

    /// Offer `replica` the newer of `revision` and the newest revision offered so far, even when
    /// it was already offered that revision before. Used when a state (such as Kafka offsets
    /// committed without replicas) can advance past the last revision offered.
    #[must_use = "an announcer that nothing drives offers nothing"]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and replica",
            bound = "one synchronous offer transition; no state guard crosses a wait"
        )
    )]
    pub fn offer_again_at(&self, replica: &ClusterNodeName, revision: u64) -> Option<Announcer> {
        let mut state = self.shared.state();
        if state.retired {
            return None;
        }
        let newest = match state.newest {
            Some(newest) => newest.max(revision),
            None => revision,
        };
        state.newest = Some(newest);
        if let Some(offers) = state.replicas.get_mut(replica) {
            offers.offered = None;
        }
        state.start_announcer(replica, newest, &self.shared)
    }

    /// Whether `replica` takes offers, as it said last.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and replica",
            bound = "one synchronous readiness read; no state guard crosses a wait"
        )
    )]
    pub fn is_replica_ready(&self, replica: &ClusterNodeName) -> bool {
        self.shared
            .state()
            .replicas
            .get(replica)
            .is_none_or(ReplicaOffers::is_ready)
    }

    /// The newest revision offered in the current history, or `None` before any offer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous offer read; no state guard crosses a wait"
        )
    )]
    pub fn newest_offered(&self) -> Option<u64> {
        self.shared.state().newest
    }

    /// Record that `replica` said, with `switch`, that it cannot take offers, so none is made to it
    /// until it says it can again or its run ends. A switch its run made before the one recorded
    /// changes nothing, and so does one of a run other than `live_run`, the one the member list
    /// names as the replica's now.
    ///
    /// `live_run` is read under this placement's lock. [`Self::replica_runs`] takes the same lock
    /// after its caller read the list, so a refusal of a run that ended either is there for it to
    /// forget or finds here that the list names another run.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and replica",
            bound = "one synchronous readiness transition; no state guard crosses a wait"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies one synchronous read of its published member list"
        )
    )]
    pub fn replica_not_ready(
        &self,
        replica: &ClusterNodeName,
        switch: ReadinessSwitch,
        live_run: impl FnOnce() -> Option<ClusterNodeIncarnation>,
    ) {
        let mut state = self.shared.state();
        let offers = state.replicas.entry(replica.clone()).or_default();
        offers.hears_not_ready(switch, live_run());
    }

    /// Record that the member list names `run` as `replica`'s run now: that the replica refused
    /// offers in another one no longer counts. Whether it did. The caller then offers it the newest
    /// revision, because nothing tells it of the ones it was not offered.
    #[must_use = "a replica whose refusal ended was not offered what is newest now"]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and replica",
            bound = "one synchronous readiness transition; no state guard crosses a wait"
        )
    )]
    pub fn replica_runs(&self, replica: &ClusterNodeName, run: ClusterNodeIncarnation) -> bool {
        let mut state = self.shared.state();
        let Some(offers) = state.replicas.get_mut(replica) else {
            return false;
        };
        offers.runs(run)
    }

    /// The replicas among `replicas` that can take offers, as each said last.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and replica",
            bound = "one synchronous readiness read; no state guard crosses a wait"
        )
    )]
    pub fn ready_replicas(
        &self,
        replicas: &BTreeSet<ClusterNodeName>,
    ) -> BTreeSet<ClusterNodeName> {
        let state = self.shared.state();
        let mut ready = BTreeSet::new();
        for replica in replicas {
            let is_ready = match state.replicas.get(replica) {
                Some(offers) => offers.is_ready(),
                None => true,
            };
            if is_ready {
                ready.insert(replica.clone());
            }
        }
        ready
    }

    /// Record that `replica` reported holding `revision` on its stable storage, and wake every task
    /// waiting for a report when that raised what the replica holds.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous progress transition; no state guard crosses a wait"
        )
    )]
    pub fn record(&self, replica: &ClusterNodeName, revision: u64) {
        let raised = self.shared.state().progress.record(replica, revision);
        if raised {
            self.shared.progressed.notify_waiters();
        }
    }

    /// Wake every task currently waiting in [`Self::wait_until`], for example after an assignment
    /// change lowered the required replica count so an already-waiting caller can re-evaluate its
    /// predicate without waiting for another replica report.
    pub fn wake_waiters(&self) {
        self.shared.progressed.notify_waiters();
    }

    /// Read what the replicas reported holding. The read runs under this placement's lock, so it
    /// stays short.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous progress transition; no state guard crosses a wait"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a synchronous read-only progress \
                                   predicate; its effects belong to that caller")
    )]
    pub fn with_progress<R>(&self, read: impl FnOnce(&ReplicaProgress) -> R) -> R {
        let state = self.shared.state();
        read(&state.progress)
    }

    /// Wait until `enough` holds for what the replicas reported.
    ///
    /// Each round registers for the next report before it reads the progress, so a report that
    /// lands between the read and the wait wakes the wait instead of being missed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous progress transition; no state guard crosses a wait"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a synchronous read-only progress \
                                   predicate; its effects belong to that caller")
    )]
    pub async fn wait_until(&self, mut enough: impl FnMut(&ReplicaProgress) -> bool) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut progressed = pin!(self.shared.progressed.notified());
            progressed.as_mut().enable();
            let satisfied = enough(&self.shared.state().progress);
            if satisfied {
                return;
            }
            progressed.await;
        }
    }

    /// What the replicas reported holding, for a task that waits for them and must not keep the
    /// replicated state alive meanwhile.
    pub fn confirmations(&self) -> ReplicaConfirmations {
        ReplicaConfirmations {
            shared: self.shared.clone(),
        }
    }

    /// Record that the owner announced a newer checkpoint: wake the task that keeps this node's
    /// copy current, or leave it the permit while it is busy.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous progress transition; no state guard crosses a wait"
        )
    )]
    pub fn announced(&self) {
        self.shared.announced.notify_one();
    }

    /// Wait for the owner's next announcement, or return at once for one that arrived while
    /// nothing waited.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous progress transition; no state guard crosses a wait"
        )
    )]
    pub async fn next_announcement(&self) {
        self.shared.announced.notified().await;
    }
}

impl Default for CheckpointReplication {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for CheckpointReplication {
    fn drop(&mut self) {
        let notify_ended = {
            let mut state = self.shared.state();
            state.retired = true;
            state.has_end_observer || !state.offering.is_empty()
        };
        if notify_ended {
            self.shared.ended.notify_waiters();
        }
    }
}

/// What the replicas of one placement reported holding, as a task beside the replicated state reads
/// it. It does not keep that state alive.
///
/// It says nothing about whether the state is still replicated: no report reaches a state its owner
/// let go of, and nothing is signalled when that happens. A task that waits through it has to learn
/// from elsewhere that its placement leads to another state by now.
#[derive(Debug, Clone)]
pub struct ReplicaConfirmations {
    shared: Arc<Shared>,
}

impl ReplicaConfirmations {
    /// Signals every report that raised a replica's progress, and a later owner history, in which no
    /// replica reported anything yet. A waiter registers for the next signal before it reads what
    /// the replicas reported, so one that lands in between is not missed.
    pub fn changed(&self) -> &Notify {
        &self.shared.progressed
    }

    /// Whether every one of `replicas` reported holding `revision` or a newer one, in the owner
    /// history the state is in now.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous progress read; no state guard crosses a wait"
        )
    )]
    pub fn cover(&self, replicas: &BTreeSet<ClusterNodeName>, revision: u64) -> bool {
        let state = self.shared.state();
        replicas
            .iter()
            .all(|replica| state.progress.holds(replica, revision))
    }
}

/// Signals when an [`Announcer`]'s owner history has been superseded or its replicated state has
/// gone away.
#[derive(Debug, Clone)]
pub struct AnnouncerEnd {
    shared: Arc<Shared>,
    lineage: Option<CheckpointLineage>,
}

impl AnnouncerEnd {
    /// Whether a later history has begun or the replicated state has gone away.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous state read; no state guard crosses a wait"
        )
    )]
    pub fn is_ended(&self) -> bool {
        let state = self.shared.state();
        state.retired || state.lineage != self.lineage
    }

    /// Wait until a later history begins or the replicated state goes away.
    ///
    /// Registers for the next end notification before reading the state, so a retirement or
    /// lineage advance landing between the check and the wait is never missed.
    pub async fn until_ended(&self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut notified = pin!(self.shared.ended.notified());
            notified.as_mut().enable();
            if self.is_ended() {
                return;
            }
            notified.await;
        }
    }
}

/// The announcer for one replica of a placement, offering the placement's newest revision to that
/// replica until it holds or was offered the newest revision, refuses offers, leaves the schedule,
/// a later history begins, or the replicated state goes away.
///
/// Dropping an announcer before it finished, as cancelling the task that drives it does, hands the
/// replica's slot back and clears any undelivered in-flight offer, so the next offer or renewal
/// starts another announcer for that replica.
#[derive(Debug)]
pub struct Announcer {
    shared: Arc<Shared>,
    replica: ClusterNodeName,
    lineage: Option<CheckpointLineage>,
    in_flight: Option<u64>,
    finished: bool,
}

/// What one replica's announcer does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnnouncerStep {
    /// Offer `revision` to this announcer's replica, then report delivered or undelivered and step
    /// again.
    Offer { revision: u64 },
    /// This replica holds the newest revision or was offered it, refuses offers, is no longer
    /// assigned, a later history began, or the replicated state is gone: the announcement ended.
    Finished,
}

impl Announcer {
    /// The replica this announcer offers to.
    pub fn replica(&self) -> &ClusterNodeName {
        &self.replica
    }

    /// The committed history this announcer was created to offer.
    pub fn lineage(&self) -> Option<CheckpointLineage> {
        self.lineage
    }

    /// Whether a later history has begun or the replicated state has gone away.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous state read; no state guard crosses a wait"
        )
    )]
    pub fn is_ended(&self) -> bool {
        let state = self.shared.state();
        state.retired || state.lineage != self.lineage
    }

    /// A cloneable end signal that resolves when a later history begins or the replicated state
    /// goes away.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous state transition; no state guard crosses a wait"
        )
    )]
    pub fn end_signal(&self) -> AnnouncerEnd {
        let mut state = self.shared.state();
        if !state.retired && state.lineage == self.lineage {
            state.has_end_observer = true;
        }
        drop(state);
        AnnouncerEnd {
            shared: self.shared.clone(),
            lineage: self.lineage,
        }
    }

    /// The next step for this announcer's replica, checking whether it is still assigned via
    /// `assigned`.
    ///
    /// Each step offers the newest revision only when the replica is assigned, takes offers, does
    /// not hold the newest revision, and was not offered it yet, and records it as offered to this
    /// replica. The announcement ends in the same step that finds nothing left to offer. A newer
    /// revision offered concurrently, or a replica that says it can take offers again, is either
    /// offered by this step or finds this replica's slot free and starts another announcer, so no
    /// offer is left without one.
    ///
    /// `assigned` reads the published assignment under this placement's lock. Whoever publishes an
    /// assignment that names this replica anew calls [`CheckpointReplication::offer_again`], which
    /// takes the same lock. So this replica is offered the revision by this step, or by the
    /// announcer the other call starts.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and revision",
            bound = "one synchronous announcement step; no state guard crosses a wait"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies one synchronous read of its published assignment"
        )
    )]
    pub fn next(&mut self, assigned: impl FnOnce() -> bool) -> AnnouncerStep {
        let mut state = self.shared.state();
        if state.retired || state.lineage != self.lineage {
            self.in_flight = None;
            self.finished = true;
            return AnnouncerStep::Finished;
        }
        self.in_flight = None;
        let still_assigned = assigned();
        if still_assigned
            && let Some(newest) = state.newest
            && !state.progress.holds(&self.replica, newest)
        {
            let ready_and_unoffered = state
                .replicas
                .get(&self.replica)
                .is_none_or(|offers| offers.is_ready() && !offers.was_offered(newest));
            if ready_and_unoffered {
                state
                    .replicas
                    .entry(self.replica.clone())
                    .or_default()
                    .offered = Some(newest);
                self.in_flight = Some(newest);
                return AnnouncerStep::Offer { revision: newest };
            }
        }
        state.offering.remove(&self.replica);
        self.finished = true;
        AnnouncerStep::Finished
    }

    /// Record that the in-flight offer returned by [`Self::next`] was delivered.
    pub fn delivered(&mut self) {
        self.in_flight = None;
    }

    /// Record that the in-flight offer returned by [`Self::next`] did not reach the replica (for
    /// example because membership dropped it or the assignment changed mid-send), clearing its
    /// offered revision so the next step or a future return will offer the newest revision again.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained checkpoint replication handle serializes progress and \
                      announcement state",
            key = "checkpoint placement and replica",
            bound = "one synchronous offer rollback; no state guard crosses a wait"
        )
    )]
    pub fn undelivered(&mut self) {
        let Some(revision) = self.in_flight.take() else {
            return;
        };
        let mut state = self.shared.state();
        if state.retired || state.lineage != self.lineage {
            return;
        }
        if let Some(offers) = state.replicas.get_mut(&self.replica)
            && offers.offered == Some(revision)
        {
            offers.offered = None;
        }
    }
}

impl Drop for Announcer {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut state = self.shared.state();
        if !state.retired && state.lineage == self.lineage {
            state.offering.remove(&self.replica);
            if let Some(revision) = self.in_flight.take()
                && let Some(offers) = state.replicas.get_mut(&self.replica)
                && offers.offered == Some(revision)
            {
                offers.offered = None;
            }
        }
    }
}

#[cfg(test)]
#[path = "replication_tests.rs"]
mod tests;
