//! Whether a node that is joining the cluster may stay in it.
//!
//! Layer: control plane.
//!
//! - **Owns.** Following one run's join from its first outbound handshake, through the clock skew
//!   to its live peers and the leader's verdict on the run, to the end of its join, and the typed
//!   refusal that stops a node the cluster cannot run beside while it is still joining.
//! - **Depends on.** The transport's join progress and prerequisite record, the cluster's gossip
//!   view, the leader's verdicts it publishes there and the clock probe, and the consensus
//!   membership this node has applied.
//! - **Must not know.** How a handshake judges two records, how the leader judges a run or admits
//!   a member, or how the node stops.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    time::Duration,
};

use error_stack::Report;
use futures_util::stream::{FuturesUnordered, StreamExt as _};
use meticulous::OptionExt as _;
use nervix_consensus::Observer;
use nervix_interconnect::{JoinProgress, JoinRefusal, Transport};
use nervix_models::{
    AdmissionVerdict, ClusterNodeIdentity, ClusterNodeName, SettingDefinition as _,
};
use nervix_primitives::sync::{Arc, CancellationToken, watch};
use thiserror::Error;
use tracing::{debug, error, info, warn};

use super::shutdown::{ShutdownCoordinator, ShutdownRequestOutcome};
use crate::cluster::{ClockProbeError, ClockSkew, ClockSkewTolerance, ClusterHandle};

/// Why a joining node stops instead of joining the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum JoinRefusedError {
    /// This node and a member of the cluster cannot run together.
    #[error("{0}")]
    Prerequisite(JoinRefusal),
    /// The cluster already has its largest membership, so it has no place for this node.
    #[error("the cluster already has its largest membership of {limit} members")]
    MembershipFull {
        /// The most members a cluster has.
        limit: usize,
    },
    /// The physical clock of a peer this node completed a handshake with is too far from its own.
    #[error(
        "the physical clock of node '{peer}' is beyond this node's {name} of {tolerance:?}: {skew}",
        name = ClockSkewTolerance::NAME
    )]
    ClockSkew {
        peer: ClusterNodeName,
        skew: ClockSkew,
        tolerance: Duration,
    },
}

/// How one run's join ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) enum JoinOutcome {
    /// The join ended with the node in the cluster.
    Admitted,
    /// The cluster cannot run beside this node; it stops.
    Refused(JoinRefusedError),
    /// The node began stopping before its join ended.
    Stopping,
}

/// What one run joins as, by the membership it recovered from durable state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum JoinStanding {
    /// A member of the membership it recovered. Its return changes neither the voters nor the
    /// quorum, so its join ends once the leader has accepted its run beside every live voter and
    /// a peer's clock has answered within tolerance.
    RecoveredMember,
    /// Outside the membership it recovered, or with none recovered. Its join ends once the
    /// membership it has applied admits it, because from then on the cluster may count it among
    /// its voters.
    Newcomer,
}

/// How the first outbound handshake of this run ended.
enum FirstHandshake {
    Joined { through: ClusterNodeName },
    Refused(JoinRefusal),
    Stopping,
}

/// What a joining node sees between two rounds of clock probes.
#[derive(Debug, Default)]
struct JoinView {
    /// Whether the membership this node has applied holds it.
    admitted: bool,
    /// The first live member of that membership whose record this node cannot run beside.
    incompatible_member: Option<JoinRefusal>,
    /// The newest leader's verdict on this run, once that leader has judged it.
    verdict: Option<AdmissionVerdict>,
    /// The peers gossip holds live: each is probed once a connection to it can carry the probe.
    live_peers: BTreeSet<ClusterNodeName>,
}

/// What a joining node does next.
#[derive(Debug, PartialEq, Eq)]
enum JoinStep {
    /// The join ended.
    Ended(JoinOutcome),
    /// Probe the clocks of these peers.
    Probe(Vec<ClusterNodeName>),
}

/// What one answered clock probe did to a run's join.
#[derive(Debug, PartialEq, Eq)]
enum ProbeAnswer {
    /// The peer's clock is within the tolerance, and the join goes on.
    Within,
    /// The answer ended the join.
    Ended(JoinOutcome),
}

/// The decisions of one run's join, from what the node has seen since its first outbound
/// handshake completed.
struct JoinJudge {
    standing: JoinStanding,
    /// The peer that handshake completed with; its clock is probed first.
    through: ClusterNodeName,
    clock_skew_tolerance: Duration,
    /// The peers whose clock answered within the tolerance.
    within: BTreeSet<ClusterNodeName>,
}

impl JoinJudge {
    fn new(
        standing: JoinStanding,
        through: ClusterNodeName,
        clock_skew_tolerance: Duration,
    ) -> Self {
        Self {
            standing,
            through,
            clock_skew_tolerance,
            within: BTreeSet::new(),
        }
    }

    /// What to do after seeing `view`. A newcomer's join ends once it is admitted, or once a live
    /// member it cannot run beside refuses it. Any joining node's join ends once the leader has
    /// refused its run, naming the voter it cannot run beside or the largest membership it would
    /// exceed, and a recovered member's once the leader has accepted its run and a peer's clock has
    /// answered within the tolerance. Otherwise every live peer whose clock has not answered within
    /// the tolerance is probed, and the one this node joined through whether gossip holds it live
    /// or not.
    fn step(&self, view: JoinView) -> JoinStep {
        if self.standing == JoinStanding::Newcomer {
            if view.admitted {
                return JoinStep::Ended(JoinOutcome::Admitted);
            }
            if let Some(refusal) = view.incompatible_member {
                return JoinStep::Ended(JoinOutcome::Refused(JoinRefusedError::Prerequisite(
                    refusal,
                )));
            }
        }
        match view.verdict {
            Some(AdmissionVerdict::Refused { voter, mismatch }) => {
                // The leader judged from the voter's side; the refusal reads from this node's.
                let refusal = JoinRefusal {
                    peer: voter,
                    mismatch: mismatch.reversed(),
                };
                return JoinStep::Ended(JoinOutcome::Refused(JoinRefusedError::Prerequisite(
                    refusal,
                )));
            }
            Some(AdmissionVerdict::MembershipFull { limit }) => {
                return JoinStep::Ended(JoinOutcome::Refused(JoinRefusedError::MembershipFull {
                    limit,
                }));
            }
            Some(AdmissionVerdict::Accepted)
                if self.standing == JoinStanding::RecoveredMember && !self.within.is_empty() =>
            {
                info!("the leader accepted this node's return beside every live voter");
                return JoinStep::Ended(JoinOutcome::Admitted);
            }
            Some(AdmissionVerdict::Accepted) | None => {}
        }
        let mut peers = Vec::new();
        if !self.within.contains(&self.through) {
            peers.push(self.through.clone());
        }
        for peer in view.live_peers {
            if peer != self.through && !self.within.contains(&peer) {
                peers.push(peer);
            }
        }
        JoinStep::Probe(peers)
    }

    /// Records the skew one answered probe of `peer` proved, with whether the membership this node
    /// has applied held it once the answer arrived, and returns whether the answer ended the join.
    fn record(&mut self, peer: ClusterNodeName, skew: ClockSkew, admitted: bool) -> ProbeAnswer {
        if skew.at_least() <= self.clock_skew_tolerance {
            if peer == self.through {
                info!(
                    peer = %peer,
                    %skew,
                    "joined the cluster through a peer whose clock is within tolerance"
                );
            } else {
                debug!(peer = %peer, %skew, "a peer's clock is within tolerance");
            }
            self.within.insert(peer);
            return ProbeAnswer::Within;
        }
        let refusal = JoinRefusedError::ClockSkew {
            peer,
            skew,
            tolerance: self.clock_skew_tolerance,
        };
        // Refusing is correct only while the node is joining: once admitted, it may already be a
        // voter the cluster's quorum counts.
        if self.standing == JoinStanding::Newcomer && admitted {
            warn!(
                refusal = %refusal,
                "a peer's clock proved beyond tolerance only after the membership admitted this \
                 node, which stays in the cluster"
            );
            return ProbeAnswer::Ended(JoinOutcome::Admitted);
        }
        ProbeAnswer::Ended(JoinOutcome::Refused(refusal))
    }
}

/// Follows the join of a node that starts with peers to reach: a bootstrap host or the members it
/// recovered. A node that bootstraps a cluster alone joins nothing, and is never supervised, so a
/// newcomer it later dials can never stop it.
pub(in crate::application) struct JoinSupervision {
    pub(in crate::application) transport: Transport,
    pub(in crate::application) cluster: Arc<ClusterHandle>,
    pub(in crate::application) observer: Observer,
    pub(in crate::application) local_node: ClusterNodeName,
    pub(in crate::application) standing: JoinStanding,
    pub(in crate::application) clock_skew_tolerance: Duration,
}

impl JoinSupervision {
    /// Follows this run's join, and stops the node when the join is refused. The refusal is sent to
    /// `refusals` first, so the node's exit reports it.
    pub(in crate::application) async fn supervise(
        self,
        stopping: CancellationToken,
        coordinator: ShutdownCoordinator,
        refusals: watch::Sender<Option<JoinRefusedError>>,
    ) {
        let JoinOutcome::Refused(refusal) = self.run(stopping).await else {
            return;
        };
        error!(refusal = %refusal, "this node was refused at join and stops");
        refusals.send_replace(Some(refusal));
        match coordinator.request_stop() {
            ShutdownRequestOutcome::Accepted(_) => {}
            ShutdownRequestOutcome::AlreadyRequested(_) => {
                debug!("the node was already stopping when its join was refused");
            }
        }
    }

    /// Follows this run's join until it ends with the node in the cluster, refused, or stopping.
    /// Every peer the judge asks for is probed at once, each probe sent until its peer answers it:
    /// as soon as a connection to the peer can carry it, or after the retry back-off while the
    /// connection that carried a failure stays. Each answer, and each change of the topology or the
    /// live nodes, judges the join again. A change of the leader's verdicts changes a live node's
    /// gossip state, so it judges the join again too.
    pub(in crate::application) async fn run(self, stopping: CancellationToken) -> JoinOutcome {
        let through = match self.first_outbound_handshake(&stopping).await {
            FirstHandshake::Joined { through } => through,
            FirstHandshake::Refused(refusal) => {
                return JoinOutcome::Refused(JoinRefusedError::Prerequisite(refusal));
            }
            FirstHandshake::Stopping => return JoinOutcome::Stopping,
        };
        let run = self.cluster.local_node_identity().await;
        let mut judge = JoinJudge::new(self.standing, through, self.clock_skew_tolerance);
        let mut topology = self.observer.subscribe_topology();
        let mut live_nodes = self.cluster.subscribe_live_node_states().await;
        let mut probes = ClockProbes::default();
        loop {
            nervix_primitives::task::consume_budget().await;
            let view = self.view(&run).await;
            let peers = match judge.step(view) {
                JoinStep::Ended(outcome) => return outcome,
                JoinStep::Probe(peers) => peers,
            };
            probes.follow(peers, &self.cluster);
            nervix_primitives::select! {
                _ = stopping.cancelled() => return JoinOutcome::Stopping,
                changed = topology.changed() => {
                    if !changed {
                        return JoinOutcome::Stopping;
                    }
                    probes.forget_unanswered();
                }
                changed = live_nodes.changed() => {
                    if changed.is_err() {
                        return JoinOutcome::Stopping;
                    }
                    probes.forget_unanswered();
                }
                Some(ended) = probes.next_ended(), if !probes.is_empty() => {
                    let EndedProbe { peer, probe } = ended;
                    match probe {
                        Ok(skew) => {
                            // The leader may have admitted this node while the probe was in
                            // flight, so the membership is read once the answer is here. A clock
                            // answering within the tolerance may be all a verdict the node
                            // already holds waits for, so the join is judged again at once.
                            let admitted = self.is_member().await;
                            if let ProbeAnswer::Ended(outcome) = judge.record(peer, skew, admitted) {
                                return outcome;
                            }
                        }
                        Err(error) => {
                            debug!(
                                peer = %peer,
                                error = %format!("{error:#}"),
                                "a peer's clock probe ended unanswered; it is probed again once \
                                 the topology or the live nodes change"
                            );
                        }
                    }
                }
            }
        }
    }

    /// Waits for the first outbound handshake of this run to complete or to be refused.
    async fn first_outbound_handshake(&self, stopping: &CancellationToken) -> FirstHandshake {
        let mut progress = self.transport.join_progress();
        loop {
            nervix_primitives::task::consume_budget().await;
            let current = progress.borrow_and_update().clone();
            match current {
                JoinProgress::Joining => {}
                JoinProgress::Joined { through } => return FirstHandshake::Joined { through },
                JoinProgress::Refused(refusal) => return FirstHandshake::Refused(refusal),
            }
            nervix_primitives::select! {
                _ = stopping.cancelled() => return FirstHandshake::Stopping,
                changed = progress.changed() => {
                    if changed.is_err() {
                        // The transport that publishes the progress has stopped with the node.
                        return FirstHandshake::Stopping;
                    }
                }
            }
        }
    }

    /// Whether the membership this node has applied holds it.
    async fn is_member(&self) -> bool {
        self.observer
            .membership_nodes()
            .await
            .contains_key(&self.local_node)
    }

    /// What this node sees now: whether it is admitted, the first live member whose record it
    /// cannot run beside, the newest leader's verdict on `run`, and its live peers. A live node
    /// outside the membership this node has applied, such as another joining node or one that was
    /// itself refused and has not left gossip yet, never refuses it.
    async fn view(&self, run: &ClusterNodeIdentity) -> JoinView {
        let membership = self.observer.membership_nodes().await;
        let local = self.transport.local_prerequisites();
        let gossip = self.cluster.gossip_state().await;
        let verdict = self.cluster.admission_verdict_of(run).await;
        let mut view = JoinView {
            admitted: membership.contains_key(&self.local_node),
            verdict,
            ..JoinView::default()
        };
        for node in gossip.live_nodes {
            if node.node_id == self.local_node {
                continue;
            }
            if view.incompatible_member.is_none()
                && membership.contains_key(&node.node_id)
                && let Some(record) = &node.prerequisites
                && let Err(mismatch) = local.verify_peer(record)
            {
                view.incompatible_member = Some(JoinRefusal {
                    peer: node.node_id.clone(),
                    mismatch,
                });
            }
            view.live_peers.insert(node.node_id);
        }
        view
    }
}

/// How a clock probe in flight ended.
struct EndedProbe {
    peer: ClusterNodeName,
    /// The skew the peer's answer proved, or the failure the probe's retries ended on.
    probe: Result<ClockSkew, Report<ClockProbeError>>,
}

/// One probe's end, or the probe's stop.
struct ProbeEnd {
    peer: ClusterNodeName,
    /// Which probe of the peer ended, so the end of a stopped one is told from its successor's.
    sequence: u64,
    probe: Option<Result<ClockSkew, Report<ClockProbeError>>>,
}

type ProbeInFlight = Pin<Box<dyn Future<Output = ProbeEnd> + Send>>;

/// The clock probes a joining node has in flight, at most one for each peer the judge asks for,
/// each sent until its peer answers it.
#[derive(Default)]
struct ClockProbes {
    /// The sequence and the stop of the probe in flight to each peer.
    running: BTreeMap<ClusterNodeName, (u64, CancellationToken)>,
    /// The peers whose probe ended unanswered. Each waits for the next change of the topology or
    /// the live nodes before it is probed again, so a failure no later probe avoids is not sent
    /// again at once.
    unanswered: BTreeSet<ClusterNodeName>,
    next_sequence: u64,
    ends: FuturesUnordered<ProbeInFlight>,
}

impl ClockProbes {
    /// Probes each of `peers` that has no probe in flight and whose probe did not end unanswered,
    /// and stops the probe of every peer not among `peers`.
    fn follow(&mut self, peers: Vec<ClusterNodeName>, cluster: &Arc<ClusterHandle>) {
        let wanted = peers.into_iter().collect::<BTreeSet<_>>();
        let mut stopped = Vec::new();
        for peer in self.running.keys() {
            if !wanted.contains(peer) {
                stopped.push(peer.clone());
            }
        }
        for peer in stopped {
            if let Some((_, stop)) = self.running.remove(&peer) {
                stop.cancel();
            }
        }
        for peer in wanted {
            if self.running.contains_key(&peer) || self.unanswered.contains(&peer) {
                continue;
            }
            let sequence = self.next_sequence;
            self.next_sequence = sequence
                .checked_add(1)
                .assured("a join starts fewer than u64::MAX clock probes");
            let stop = CancellationToken::new();
            self.running.insert(peer.clone(), (sequence, stop.clone()));
            let cluster = Arc::clone(cluster);
            self.ends.push(Box::pin(async move {
                let probe = nervix_primitives::select! {
                    biased;
                    _ = stop.cancelled() => None,
                    probe = cluster.probe_clock_skew(&peer) => Some(probe),
                };
                ProbeEnd {
                    peer,
                    sequence,
                    probe,
                }
            }));
        }
    }

    /// Lets every peer whose probe ended unanswered be probed again.
    fn forget_unanswered(&mut self) {
        self.unanswered.clear();
    }

    fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// The next probe in flight that ended. A stopped probe's end is passed over.
    async fn next_ended(&mut self) -> Option<EndedProbe> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let ProbeEnd {
                peer,
                sequence,
                probe,
            } = self.ends.next().await?;
            let Some(probe) = probe else {
                continue;
            };
            match self.running.get(&peer) {
                Some((running, _)) if *running == sequence => {}
                Some(_) | None => continue,
            }
            self.running.remove(&peer);
            if probe.is_err() {
                self.unanswered.insert(peer.clone());
            }
            return Some(EndedProbe { peer, probe });
        }
    }
}

#[cfg(test)]
#[path = "join_supervision_tests.rs"]
mod tests;
