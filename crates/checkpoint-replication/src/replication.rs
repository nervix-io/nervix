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
/// each replica said it can take an offer, and offers its newest checkpoint once to each replica
/// that can take it and does not hold it yet, through one [`Announcer`] at a time. Nothing offers
/// a revision again on a timer: a replica that could not take an offer says so, and says when it
/// can again, which offers it the newest checkpoint then. As a replica, this node wakes the task
/// that keeps its copy current when the owner announces a newer checkpoint.
///
/// The state this replicates holds it for as long as that state lives. Dropping it retires the
/// replication: nothing is offered any more, and a running announcer finishes at its next step.
#[derive(Debug)]
pub struct CheckpointReplication {
    shared: Arc<Shared>,
}

/// What the replicated state shares with the announcer offering its checkpoint.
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
    /// The announcement, the replicas' progress and what each replica said and was offered change
    /// together, under a lock that belongs to this one placement and is never held across an
    /// await.
    state: Mutex<ReplicationState>,
    /// Signals every report that raised a replica's progress.
    progressed: Notify,
    /// Signals the owner's announcement of a newer checkpoint to the replica task that keeps this
    /// node's copy current. One that arrives while that task is busy is kept as its permit.
    announced: Notify,
}

#[derive(Debug, Default)]
struct ReplicationState {
    lineage: Option<CheckpointLineage>,
    progress: ReplicaProgress,
    announcement: Announcement,
    /// The newest revision the owner offered, which a replica that says it can take offers again
    /// is offered.
    newest: Option<u64>,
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

/// Whether an announcer offers a revision, and which.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Announcement {
    /// No announcer runs.
    #[default]
    Idle,
    /// One announcer offers `revision` to the replicas that can take it and do not hold it yet.
    Offering { revision: u64 },
    /// The replicated state is gone, so nothing is offered any more.
    Retired,
}

impl Shared {
    /// The announcement and progress of this placement, locked for one short change that never
    /// crosses an await.
    fn state(&self) -> MutexGuard<'_, ReplicationState> {
        self.state.lock()
    }
}

impl ReplicationState {
    /// Have an announcer offer `revision`, or the newer revision one already offers, and return a
    /// new announcer when none was offering.
    fn announce(&mut self, revision: u64, shared: &Arc<Shared>) -> Option<Announcer> {
        self.newest = Some(match self.newest {
            Some(newest) => newest.max(revision),
            None => revision,
        });
        match self.announcement {
            Announcement::Idle => {}
            Announcement::Offering { revision: offered } => {
                self.announcement = Announcement::Offering {
                    revision: offered.max(revision),
                };
                return None;
            }
            Announcement::Retired => return None,
        }
        self.announcement = Announcement::Offering { revision };
        Some(Announcer {
            shared: shared.clone(),
            lineage: self.lineage,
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
            }),
        }
    }

    /// Go on in the committed owner history `lineage`.
    ///
    /// A later history has no progress or outstanding offers in common with the preceding one, even
    /// if its first local revision is smaller. An earlier one changes nothing: the installation of
    /// a history and the publication of a state that carries one can reach this in either order.
    ///
    /// What each replica said about taking offers goes on into the later history. An older switch
    /// can still arrive, and only the newest one on record tells it from a newer one. A replica
    /// that takes offers in the later history, and refused those of the one before, says so itself.
    pub fn set_lineage(&self, lineage: CheckpointLineage) {
        let mut state = self.shared.state();
        if let Some(current) = state.lineage
            && current >= lineage
        {
            return;
        }
        let mut replicas = std::mem::take(&mut state.replicas);
        for offers in replicas.values_mut() {
            offers.offered = None;
        }
        *state = ReplicationState {
            lineage: Some(lineage),
            replicas,
            ..ReplicationState::default()
        };
        drop(state);
        self.shared.progressed.notify_waiters();
        self.shared.announced.notify_one();
    }

    /// Go on in the committed owner history `lineage` with the same state, offering its newest
    /// revision once more in the later history.
    ///
    /// Progress and earlier offers belong to the history before, so they are cleared; what each
    /// replica said about taking offers stays, as in [`Self::set_lineage`]. The newest revision
    /// stays on record — raised to `revision` when the state holds a newer one than it last
    /// offered — so a replica that says it can take offers again after the change is offered it in
    /// the later history, and an announcer is returned when there is a revision to offer.
    ///
    /// An earlier or equal history changes nothing.
    #[must_use = "an announcer that nothing drives offers nothing"]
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
    pub fn continue_lineage(
        &self,
        lineage: CheckpointLineage,
        revision: Option<u64>,
    ) -> Option<Announcer> {
        let mut state = self.shared.state();
        if let Some(current) = state.lineage
            && current >= lineage
        {
            return None;
        }
        let newest = match (state.newest, revision) {
            (Some(offered), Some(held)) => Some(offered.max(held)),
            (Some(offered), None) => Some(offered),
            (None, Some(held)) => Some(held),
            (None, None) => None,
        };
        let mut replicas = std::mem::take(&mut state.replicas);
        for offers in replicas.values_mut() {
            offers.offered = None;
        }
        *state = ReplicationState {
            lineage: Some(lineage),
            replicas,
            newest,
            ..ReplicationState::default()
        };
        let announcer = newest.and_then(|revision| state.announce(revision, &self.shared));
        drop(state);
        self.shared.progressed.notify_waiters();
        self.shared.announced.notify_one();
        announcer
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

    /// Offer `revision` to the replicas.
    ///
    /// An announcer already offering keeps offering the newer of its revision and `revision`, and
    /// nothing is returned. Otherwise the returned announcer offers `revision`, and the caller
    /// drives it until it finishes. A retired replication offers nothing.
    #[must_use = "an announcer that nothing drives offers nothing"]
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
    pub fn offer(&self, revision: u64) -> Option<Announcer> {
        self.shared.state().announce(revision, &self.shared)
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

    /// Offer `replica` the newest revision again, and return the announcer that offers it when none
    /// runs: it says it takes offers again, its refusal ended with the run that made it, an offer
    /// to it ended undelivered and its link returned, or the schedule names it a replica anew. A
    /// replica that said it cannot take offers is still offered nothing.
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
        if let Some(offers) = state.replicas.get_mut(replica) {
            offers.offered = None;
        }
        let newest = state.newest?;
        state.announce(newest, &self.shared)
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
        self.shared.state().announcement = Announcement::Retired;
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

/// The one announcer of a placement, offering its newest revision once to each replica that can
/// take it and does not hold it yet.
///
/// Dropping an announcer before it finished, as cancelling the task that drives it does, hands its
/// announcement back, so the next offer starts another announcer.
#[derive(Debug)]
pub struct Announcer {
    shared: Arc<Shared>,
    lineage: Option<CheckpointLineage>,
    finished: bool,
}

/// What an announcer does next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnnouncerStep {
    /// Offer `revision` to `lagging`, the replicas that can take it, do not hold it yet and were
    /// not offered it yet, then step again.
    Offer {
        revision: u64,
        lagging: BTreeSet<ClusterNodeName>,
    },
    /// Every replica that can take an offer holds the revision offered or was offered it, the
    /// placement has no replicas, or the replicated state is gone: the announcement ended.
    Finished,
}

impl Announcer {
    /// The committed history this announcer was created to offer.
    pub fn lineage(&self) -> Option<CheckpointLineage> {
        self.lineage
    }

    /// The next step for the placement's replicas, which `replicas` reads.
    ///
    /// Each step offers the revision only to the replicas it was not offered to yet, and records
    /// it as offered to them, so a revision is offered to a replica once. The announcement ends in
    /// the same step that finds nobody left to offer it to. A newer revision offered concurrently,
    /// or a replica that says it can take offers again, is either offered by this step or finds the
    /// announcement ended and starts another announcer, so no offer is left without one.
    ///
    /// `replicas` reads the published assignment under this placement's lock. Whoever publishes an
    /// assignment that names a replica anew offers to it again afterwards
    /// ([`CheckpointReplication::offer_again`]), which takes the same lock. So that replica is
    /// offered the revision by this step, or by the announcer the other call starts.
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
    pub fn next(&mut self, replicas: impl FnOnce() -> BTreeSet<ClusterNodeName>) -> AnnouncerStep {
        let mut state = self.shared.state();
        if state.lineage != self.lineage {
            self.finished = true;
            return AnnouncerStep::Finished;
        }
        let Announcement::Offering { revision } = state.announcement else {
            // The replicated state is gone. Only this announcer hands the announcement back to
            // idle, and it finishes when it does.
            self.finished = true;
            return AnnouncerStep::Finished;
        };
        let mut lagging = BTreeSet::new();
        for replica in state.progress.awaiting(&replicas(), revision) {
            let offers = state.replicas.entry(replica.clone()).or_default();
            if !offers.is_ready() || offers.was_offered(revision) {
                continue;
            }
            offers.offered = Some(revision);
            lagging.insert(replica);
        }
        if !lagging.is_empty() {
            return AnnouncerStep::Offer { revision, lagging };
        }
        state.announcement = Announcement::Idle;
        self.finished = true;
        AnnouncerStep::Finished
    }
}

impl Drop for Announcer {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut state = self.shared.state();
        if state.lineage == self.lineage
            && let Announcement::Offering { .. } = state.announcement
        {
            state.announcement = Announcement::Idle;
        }
    }
}

#[cfg(test)]
#[path = "replication_tests.rs"]
mod tests;
