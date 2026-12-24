//! What this node's own probes found of the members' runs, the first-hand evidence about each run
//! that placement takes from it, and the runs availability lists by it.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Publishing the run probes to whoever judges by them, gathering what this node knows
//!   first-hand of each member's run (what its probes say, whether it advertised that it is
//!   terminating, and whether it reported that it runs no graph), listing the runs that answer but
//!   gossip does not, waiting for another set of runs to answer, and the watch of the probes a relay
//!   sender keeps, and a statement that was called off takes, to learn when this node can no longer
//!   reach a run.
//! - **Depends on.** The probe owner, the local run's identity, the gossip view availability is
//!   composed from, each run's own advertisement and the runs its caller names as running no graph.
//! - **Must not know.** Raft, recorded verdicts or schedules.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "management health coordinates topology outside record processing"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use meticulous::ResultExt as _;
use nervix_consensus::{GossipNode, GossipState};
use nervix_interconnect::{HealthProbeAnswer, LossRuling, RunProbes, RunStanding};
use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{StdArc, watch},
    time::Instant,
};

use super::{ClusterHandle, KEY_TERMINATING, cluster_node_identity};

/// What this node knows first-hand of the members' runs, beside what is committed about them.
#[derive(Debug, Clone)]
pub(crate) struct RunEvidence {
    local: ClusterNodeIdentity,
    probes: RunProbes,
    observed_at: Instant,
    interval: Duration,
    terminating: BTreeSet<ClusterNodeIdentity>,
    /// The runs that said they run no graph, because they could not build the committed ones.
    without_graphs: BTreeSet<ClusterNodeIdentity>,
}

impl RunEvidence {
    /// What this node knows of the run of `member` that `recorded` names. It answers for its own
    /// run itself.
    pub(crate) fn standing(
        &self,
        member: &ClusterNodeName,
        recorded: Option<ClusterNodeIncarnation>,
    ) -> RunStanding {
        if member != self.local.node_id() {
            return self
                .probes
                .standing(member, recorded, self.observed_at, self.interval);
        }
        if recorded == Some(self.local.incarnation()) {
            return RunStanding::Answering;
        }
        RunStanding::Unrecorded(self.local.incarnation())
    }

    /// Whether `run` advertised that it is terminating. A run keeps that advertisement until it
    /// exits, so it holds however long ago this node heard it.
    pub(crate) fn is_terminating(&self, run: &ClusterNodeIdentity) -> bool {
        self.terminating.contains(run)
    }

    /// The evidence with `runs` known to run no graph.
    pub(crate) fn with_runs_without_graphs(mut self, runs: BTreeSet<ClusterNodeIdentity>) -> Self {
        self.without_graphs = runs;
        self
    }

    /// Whether `run` said that it runs no graph, because it could not build the committed ones.
    pub(crate) fn runs_no_graph(&self, run: &ClusterNodeIdentity) -> bool {
        self.without_graphs.contains(run)
    }
}

#[cfg(test)]
impl RunEvidence {
    /// The evidence of the node whose run is `local`, whose probes found `probes` by `observed_at`.
    pub(crate) fn of_probes(
        local: ClusterNodeIdentity,
        probes: RunProbes,
        observed_at: Instant,
        interval: Duration,
    ) -> Self {
        Self {
            local,
            probes,
            observed_at,
            interval,
            terminating: BTreeSet::new(),
            without_graphs: BTreeSet::new(),
        }
    }

    /// The evidence with `run` known to be terminating.
    pub(crate) fn with_terminating(mut self, run: ClusterNodeIdentity) -> Self {
        self.terminating.insert(run);
        self
    }
}

/// Waits for other runs to answer this node's probes than when its caller last read who does.
pub(super) struct PresentRunsWatcher<'a> {
    probes: watch::Receiver<RunProbes>,
    interval: &'a ArcSwap<Duration>,
    /// The runs present when the watcher subscribed, and then when each wait returned. A caller
    /// subscribes before it reads, so a run it has not read yet always differs from these.
    observed: BTreeSet<ClusterNodeIdentity>,
}

impl<'a> PresentRunsWatcher<'a> {
    pub(super) fn new(
        mut probes: watch::Receiver<RunProbes>,
        interval: &'a ArcSwap<Duration>,
    ) -> Self {
        let observed = probes
            .borrow_and_update()
            .present_runs(Instant::now(), **interval.load());
        Self {
            probes,
            interval,
            observed,
        }
    }

    /// Waits until other runs are present than the caller last read, however that came about: a
    /// probe ended, a member's recorded run changed, or the probes of one failed for the whole
    /// interval.
    pub(super) async fn wait_for_change(&mut self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let now = Instant::now();
            let interval = **self.interval.load();
            let (present, next_transition) = {
                let probes = self.probes.borrow_and_update();
                (
                    probes.present_runs(now, interval),
                    probes.next_transition(now, interval),
                )
            };
            if present != self.observed {
                self.observed = present;
                return;
            }
            nervix_primitives::select! {
                changed = self.probes.changed() => changed.assured(
                    "the cluster handle retains its run probes for its lifetime",
                ),
                _ = async {
                    match next_transition {
                        Some(transition) => nervix_primitives::declare_timer!(silence, "A run stops being present by silence", nervix_primitives::time::sleep_until(transition)).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {}
            }
        }
    }
}

/// What this node's probes must have found of a run before a wait for it ends.
#[derive(Clone, Copy)]
enum RunAbsence {
    /// The latest probe of the run failed, however long probes have failed since.
    Unreachable,
    /// Every probe of the run failed for the whole node-unavailability interval.
    Silent,
    /// The run is silent, or its node is no member of the cluster any more, and nobody probes it.
    Lost,
}

impl RunAbsence {
    /// Whether `probes` say so at `now` of the run that `node`'s record names.
    fn is_found_by(
        self,
        probes: &RunProbes,
        node: &ClusterNodeName,
        now: Instant,
        interval: Duration,
    ) -> bool {
        let standing = probes.followed_standing(node, now, interval);
        match self {
            Self::Unreachable => standing.is_unreachable(),
            Self::Silent => standing.is_silent(),
            Self::Lost => standing.is_silent() || !probes.follows(node),
        }
    }
}

/// Resolves once `probes` found `absence` of the run that `node`'s record names. A run that no
/// probe has decided about never resolves it, and a node the probes do not follow resolves only
/// [`RunAbsence::Lost`]. Its caller keeps a sender of `probes` for as long as it waits.
///
/// Each result, like each change of the interval and of the members, changes `probes`, and a run
/// whose probes fail goes on being probed. Such a change therefore decides each absence, and the
/// wait needs no timer. It subscribes before it reads, so a change made while it starts is not
/// missed.
async fn until_followed_run_absent(
    mut probes: watch::Receiver<RunProbes>,
    interval: &ArcSwap<Duration>,
    node: &ClusterNodeName,
    absence: RunAbsence,
) {
    loop {
        nervix_primitives::task::consume_budget().await;
        let found = absence.is_found_by(
            &probes.borrow_and_update(),
            node,
            Instant::now(),
            **interval.load(),
        );
        if found {
            return;
        }
        probes
            .changed()
            .await
            .assured("the caller keeps a sender of the run probes for as long as it waits");
    }
}

/// What tells its holder when this node can no longer reach a run: the channel of this node's run
/// probes, which it keeps open, and the interval they are judged by. A relay sender keeps one from
/// the moment its node attaches to its cluster.
#[derive(Clone)]
pub(crate) struct RunProbesWatch {
    probes: watch::Sender<RunProbes>,
    interval: StdArc<ArcSwap<Duration>>,
}

impl RunProbesWatch {
    /// Resolves once this node's own probes cannot reach the run that `node`'s record names: the
    /// latest probe of it failed, however long probes have failed since.
    pub(crate) async fn until_unreachable(&self, node: &ClusterNodeName) {
        self.until_absent(node, RunAbsence::Unreachable).await;
    }

    /// Resolves once every probe this node sent the run that `node`'s record names has failed for
    /// the whole node-unavailability interval, the evidence by which this node rules a run lost.
    pub(crate) async fn until_silent(&self, node: &ClusterNodeName) {
        self.until_absent(node, RunAbsence::Silent).await;
    }

    /// Resolves once `node` is not to be expected back: the run its record names is silent, as
    /// [`Self::until_silent`] has it, or `node` is no member of the cluster any more.
    pub(crate) async fn until_lost(&self, node: &ClusterNodeName) {
        self.until_absent(node, RunAbsence::Lost).await;
    }

    async fn until_absent(&self, node: &ClusterNodeName, absence: RunAbsence) {
        until_followed_run_absent(self.probes.subscribe(), &self.interval, node, absence).await;
    }
}

/// Lists in `availability` each of `present`, the recorded runs that answer this node's probes,
/// unless it lists that run or a later one of the same node already. A run that `known_nodes`
/// describes keeps what it advertised.
pub(super) fn list_present_runs(
    availability: &mut GossipState,
    present: BTreeSet<ClusterNodeIdentity>,
    known_nodes: &BTreeMap<ClusterNodeName, GossipNode>,
) {
    let listed = availability.latest_nodes_by_id();
    for run in present {
        if let Some(node) = listed.get(run.node_id())
            && node.incarnation >= run.incarnation()
        {
            continue;
        }
        let node = match known_nodes.get(run.node_id()) {
            Some(known) if known.identity() == run => known.clone(),
            Some(_) | None => GossipNode::undiscovered(&run),
        };
        availability.dead_node_ids.remove(run.node_id());
        availability.live_nodes.push(node);
    }
}

impl ClusterHandle {
    /// Makes `members` the members whose runs this node probes, each with the run its record names.
    pub(crate) fn follow_member_runs(
        &self,
        members: &BTreeMap<ClusterNodeName, Option<ClusterNodeIncarnation>>,
    ) {
        self.run_probes
            .send_if_modified(|probes| probes.follow(members));
    }

    /// Takes what one probe of `node` came back with, sent while `recorded` was its recorded run.
    pub(crate) fn record_run_probe(
        &self,
        node: &ClusterNodeName,
        recorded: Option<ClusterNodeIncarnation>,
        answer: &HealthProbeAnswer,
        observed_at: Instant,
    ) {
        self.run_probes.send_if_modified(|probes| {
            probes.record(
                node,
                recorded,
                answer,
                observed_at,
                self.node_unavailability_timeout(),
            )
        });
    }

    /// The recorded runs that answer this node's probes now.
    pub(crate) fn present_runs(&self) -> BTreeSet<ClusterNodeIdentity> {
        self.run_probes
            .borrow()
            .present_runs(Instant::now(), self.node_unavailability_timeout())
    }

    /// The recorded runs no probe of this node has ended for yet, since this node began to follow
    /// them: it has no evidence whether they answer.
    pub(crate) fn unprobed_runs(&self) -> BTreeSet<ClusterNodeIdentity> {
        self.run_probes.borrow().unprobed_runs()
    }

    pub(super) fn subscribe_present_runs(&self) -> PresentRunsWatcher<'_> {
        PresentRunsWatcher::new(
            self.run_probes.subscribe(),
            &self.node_unavailability_timeout,
        )
    }

    /// The change to the recorded verdict about `run` that this node's probes call for now, given
    /// whether the run is recorded lost. This node answers for its own run itself.
    pub(crate) fn loss_ruling(&self, run: &ClusterNodeIdentity, lost: bool) -> Option<LossRuling> {
        if run.node_id() == self.local_run.node_id() {
            if lost && run == &self.local_run {
                return Some(LossRuling::Withdraw);
            }
            return None;
        }
        self.run_probes.borrow().ruling(
            run,
            lost,
            Instant::now(),
            self.node_unavailability_timeout(),
        )
    }

    /// A receiver that reports every change of what the run probes found.
    pub(crate) fn subscribe_run_probes(&self) -> watch::Receiver<RunProbes> {
        self.run_probes.subscribe()
    }

    /// The run probes for whoever waits for an answer only as long as this node reaches the run it
    /// comes from. A relay sender takes them once as its node attaches to its cluster, so a delivery
    /// still asking an owner that failover replaced can end once this node's probes cannot reach
    /// that owner. A statement that was called off takes them to end without an owner's answer.
    pub(crate) fn run_probes_watch(&self) -> RunProbesWatch {
        RunProbesWatch {
            probes: self.run_probes.clone(),
            interval: StdArc::clone(&self.node_unavailability_timeout),
        }
    }

    /// When the standing of a run next changes without another probe.
    pub(crate) fn next_run_transition(&self) -> Option<Instant> {
        self.run_probes
            .borrow()
            .next_transition(Instant::now(), self.node_unavailability_timeout())
    }

    /// What this node's own probes and gossip know of the members' runs. The caller adds which of
    /// them run no graph, which the runs report to the control plane.
    pub(crate) async fn run_evidence(&self) -> RunEvidence {
        let terminating = self.terminating_runs().await;
        RunEvidence {
            local: self.local_run.clone(),
            probes: self.run_probes.borrow().clone(),
            observed_at: Instant::now(),
            interval: self.node_unavailability_timeout(),
            terminating,
            without_graphs: BTreeSet::new(),
        }
    }

    /// Every run this node knows advertised that it is terminating, however long ago it was heard.
    async fn terminating_runs(&self) -> BTreeSet<ClusterNodeIdentity> {
        let chitchat = self.chitchat.lock().await;
        chitchat
            .node_states()
            .iter()
            .filter(|(_, state)| state.get(KEY_TERMINATING).is_some())
            .filter_map(|(node, _)| cluster_node_identity(node))
            .collect()
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
