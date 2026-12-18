//! Completion of authoritative control-plane effects on every live node, or on the live nodes an
//! effect names.
//!
//! Layer: control plane.
//!
//! - **Owns.** The barriers for a fixed revision over every live node or over named live nodes:
//!   authoritative visibility, runtime preparation and readiness, and HTTPS listener installation;
//!   which of their failures a wait for a committed change waits out, and the rounds it runs them in.
//! - **Depends on.** Consensus for the committed revision, cluster availability, and the
//!   incarnation-bound application progress each node records, reports and answers queries for.
//! - **Must not know.** Session transports, Plexus syntax, data-plane tasks, or payloads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use error_stack::Report;
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::ResultExt as _;
use nervix_consensus::{LeaderTenure, Observer};
use nervix_interconnect::{
    ApplicationCompletionPeersRequest, ApplicationCompletionPeersResponse, ApplicationProgress,
    ApplicationProgressPhase, ApplicationRevisionRequest, HandlerRegistrationError,
    HttpsListenerInstallation, HttpsListenerInstallationRequest, RuntimeApplicationFailure,
    Transport,
};
use nervix_models::{ClusterNodeIdentity, ClusterNodeName};
use nervix_primitives::sync::Arc;
use nervix_recovery::Reported as _;
use thiserror::Error;

use super::{session_service::SessionServiceImpl, tls::HttpsListenerCertificates};
use crate::cluster::ClusterHandle;

mod exchanges;
#[cfg(test)]
mod held_tests;
#[cfg(test)]
mod model;
mod observation;
mod progress;
mod rounds;
#[cfg(all(test, feature = "shuttle"))]
mod rounds_shuttle_tests;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;

use exchanges::Followed;
pub(in crate::application) use exchanges::{CompletionExchanges, TransportWire};
#[cfg(all(test, feature = "shuttle"))]
pub(in crate::application) use model::wait_for_model_runtime_revision_ready;
use observation::{
    AddressedTerm, AvailabilityWatch as _, LeadershipWatch as _, ObservedAvailability,
    ObservedLeadership,
};
#[cfg(test)]
pub(in crate::application) use progress::record_authoritative_progress;
pub(in crate::application) use progress::{
    ApplicationProgressState, register_application_progress_report_handler,
    spawn_application_progress_reporting, spawn_authoritative_progress_recording,
};
pub(in crate::application) use rounds::{CompletionRounds, FirstRound, Round, Rounds};

/// Registers the handler that answers this incarnation's progress record to a revision query, once
/// that record differs from the one the asker holds.
pub(in crate::application) fn register_application_revision_handler(
    progress: ApplicationProgressState,
    interconnect: &Transport,
    #[cfg(feature = "testing")] fault_injection: crate::FaultInjection,
) -> Result<(), Report<HandlerRegistrationError>> {
    interconnect.register_handler::<ApplicationRevisionRequest, _, _>(move |_context, request| {
        let progress = progress.clone();
        #[cfg(feature = "testing")]
        let fault_injection = fault_injection.clone();
        async move {
            let ApplicationRevisionRequest { held } = request;
            let answer = progress.record_differing_from(held.as_ref()).await;
            #[cfg(feature = "testing")]
            let answer = {
                fault_injection
                    .pause_application_revision_response_if_armed(answer.identity.node_id())
                    .await;
                // A held response carries the record this incarnation reached by its release.
                progress.local()
            };
            answer
        }
    })
}

/// Registers the handler that answers a follower's barrier with this leader's participants and the
/// progress it holds for them, once they differ from the view the follower holds.
pub(in crate::application) fn register_completion_peers_handler(
    cluster: Arc<ClusterHandle>,
    consensus: Observer,
    progress: ApplicationProgressState,
    interconnect: &Transport,
) -> Result<(), Report<HandlerRegistrationError>> {
    interconnect.register_handler::<ApplicationCompletionPeersRequest, _, _>(
        move |_context, request| {
            let cluster = cluster.clone();
            let consensus = consensus.clone();
            let progress = progress.clone();
            async move {
                let ApplicationCompletionPeersRequest { term, held } = request;
                LeaderView {
                    leadership: &consensus,
                    availability: &*cluster,
                    progress: &progress,
                }
                .answer(term, held)
                .await
            }
        },
    )
}

/// What a leader's completion view is read from: the leadership its node observes, its
/// availability view and the progress it holds.
pub(in crate::application) struct LeaderView<'a, L, A> {
    pub(in crate::application) leadership: &'a L,
    pub(in crate::application) availability: &'a A,
    pub(in crate::application) progress: &'a ApplicationProgressState,
}

impl<L: ObservedLeadership, A: ObservedAvailability> LeaderView<'_, L, A> {
    /// The view this node gives while it leads `term`: its incarnation, the incarnations its
    /// availability view holds live with its own, and the progress it holds for them. Absent once
    /// the leadership `leadership` reads no longer names this node leading `term` after it read its
    /// availability view.
    async fn read(
        &self,
        term: u64,
        leadership: &L::Watch,
    ) -> Option<ApplicationCompletionPeersResponse> {
        let leader = self.progress.identity();
        let mut peers = self.availability.live().await;
        peers.insert(leader.clone());
        let still_leads = AddressedTerm::of(leader.node_id(), term, leadership.tenure().as_ref())
            == AddressedTerm::Led;
        if !still_leads {
            return None;
        }
        let progress = self.progress.progress_of(&peers);
        Some(ApplicationCompletionPeersResponse {
            leader,
            term,
            peers: peers.into_iter().collect(),
            progress,
        })
    }

    /// Answers a follower that observes this node leading `term` and holds `held` from it: with this
    /// node's view once it leads `term` and that view differs from `held`, or with nothing once it
    /// observes `term` or a later term without leading it. It registers for a report, an advance of
    /// its own record, a change of its availability view and a change of its leadership before it
    /// reads them, so any of them after that read wakes it.
    pub(in crate::application) async fn answer(
        &self,
        term: u64,
        held: Option<ApplicationCompletionPeersResponse>,
    ) -> Option<ApplicationCompletionPeersResponse> {
        let local = self.progress.identity();
        let mut observer = self.progress.observer();
        let mut leadership = self.leadership.watch();
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut availability = self.availability.watch().await;
            drop(observer.observe());
            match AddressedTerm::of(local.node_id(), term, leadership.tenure().as_ref()) {
                AddressedTerm::Led => {
                    if let Some(view) = self.read(term, &leadership).await
                        && held.as_ref() != Some(&view)
                    {
                        return Some(view);
                    }
                }
                AddressedTerm::NotLed => return None,
                // The follower learned of this node's term from this node, which leads it already
                // and does not observe that yet.
                AddressedTerm::Unobserved => {
                    if !leadership.changed().await {
                        return None;
                    }
                    continue;
                }
            }
            nervix_primitives::select! {
                () = observer.changed() => {}
                () = availability.changed() => {}
                changed = leadership.changed() => {
                    if !changed {
                        return None;
                    }
                }
            }
        }
    }
}

/// The participants of one barrier wake and the progress the leader held for them.
#[derive(Debug, PartialEq, Eq)]
struct CompletionParticipants {
    peers: BTreeSet<ClusterNodeIdentity>,
    /// The leader's own record and the latest report each other peer sent the leader.
    progress: Vec<ApplicationProgress>,
}

/// One leader observation: the tenure it was made in and the participants it named.
struct CompletionView {
    tenure: LeaderTenure,
    participants: CompletionParticipants,
}

/// Accepts a leader's answer only from the leader and term the barrier observed, with the leader's
/// own incarnation among its peers, and adds the local incarnation. Progress for an incarnation the
/// answer does not name is dropped.
fn accepted_completion_participants(
    response: ApplicationCompletionPeersResponse,
    expected_leader: &ClusterNodeName,
    expected_term: u64,
    local_identity: &ClusterNodeIdentity,
) -> Option<CompletionParticipants> {
    if response.leader.node_id() != expected_leader || response.term != expected_term {
        return None;
    }
    let mut peers = response.peers.into_iter().collect::<BTreeSet<_>>();
    if !peers.contains(&response.leader) {
        return None;
    }
    peers.insert(local_identity.clone());
    let mut progress = Vec::new();
    for held in response.progress {
        if peers.contains(&held.identity) {
            progress.push(held);
        }
    }
    Some(CompletionParticipants { peers, progress })
}

/// All completion participants come from one leader health observation. A follower cannot retire
/// a peer merely because its own interconnect is impaired, or keep waiting for a peer the leader
/// has already removed from the active schedule. The local incarnation always participates. The
/// leader also answers the progress it holds for the participants, so a follower's barrier sees
/// the reports the other followers sent the leader.
///
/// This is one observation, answered as soon as the leader of the observed term observes its own
/// tenure: the HTTPS listener installation wait reads it. A revision barrier follows the leader's
/// view through its node's exchanges instead.
async fn completion_view(
    cluster: &ClusterHandle,
    consensus: &Observer,
    interconnect: &Transport,
    progress: &ApplicationProgressState,
    local_identity: &ClusterNodeIdentity,
) -> Option<CompletionView> {
    let tenure = consensus.current_leader_tenure()?;
    if tenure.leader_id() == local_identity.node_id() {
        let mut peers = cluster.availability_state().await.live_identities();
        peers.insert(local_identity.clone());
        if consensus.current_leader_tenure().as_ref() != Some(&tenure) {
            return None;
        }
        let held = progress.progress_of(&peers);
        return Some(CompletionView {
            tenure,
            participants: CompletionParticipants {
                peers,
                progress: held,
            },
        });
    }

    let response = match interconnect
        .request(
            tenure.leader_id(),
            ApplicationCompletionPeersRequest {
                term: tenure.term(),
                held: None,
            },
        )
        .await
    {
        Ok(Some(response)) => response,
        Ok(None) => return None,
        Err(error) => {
            Err::<(), _>(error).reported("observe completion peers");
            return None;
        }
    };
    if consensus.current_leader_tenure().as_ref() != Some(&tenure) {
        return None;
    }
    let participants = accepted_completion_participants(
        response,
        tenure.leader_id(),
        tenure.term(),
        local_identity,
    )?;
    Some(CompletionView {
        tenure,
        participants,
    })
}

#[derive(Clone, Copy)]
pub(in crate::application) enum ApplicationRevisionPhase {
    Authoritative,
    RuntimePrepared,
    RuntimeReady,
}

impl ApplicationRevisionPhase {
    /// The phase of a progress record this barrier phase reads.
    const fn progress_phase(self) -> ApplicationProgressPhase {
        match self {
            Self::Authoritative => ApplicationProgressPhase::Authoritative,
            Self::RuntimePrepared => ApplicationProgressPhase::RuntimePrepared,
            Self::RuntimeReady => ApplicationProgressPhase::RuntimeReady,
        }
    }

    /// Whether `progress` reached `revision`, or a later revision, in this phase. A phase the
    /// incarnation has not reached completes no revision.
    fn is_complete(self, progress: &ApplicationProgress, revision: u64) -> bool {
        let Some(reached) = progress.reached(self.progress_phase()) else {
            return false;
        };
        reached >= revision
    }

    /// The runtime failure that keeps `progress` from reaching `revision` in this phase: the
    /// incarnation failed to prepare that revision or a later one, and has not prepared it since.
    /// An authoritative revision fails at no runtime.
    fn failure(
        self,
        progress: &ApplicationProgress,
        revision: u64,
    ) -> Option<&RuntimeApplicationFailure> {
        match self {
            Self::Authoritative => None,
            Self::RuntimePrepared | Self::RuntimeReady => {
                let failure = progress.runtime_failure()?;
                if failure.revision < revision || self.is_complete(progress, revision) {
                    return None;
                }
                Some(failure)
            }
        }
    }
}

/// The live process incarnations a revision barrier waits for, of those the leader's effective
/// availability view requires.
#[derive(Clone, Copy)]
pub(in crate::application) enum ApplicationRevisionParticipants<'a> {
    /// Every live incarnation, the local one included.
    EveryLiveNode,
    /// The live incarnations of these nodes alone. The local incarnation takes part only when its
    /// node is named.
    LiveAmong(&'a BTreeSet<ClusterNodeName>),
}

impl ApplicationRevisionParticipants<'_> {
    /// Keeps, of the incarnations the leader's view requires, those this barrier waits for.
    fn retain(self, expected_nodes: &mut BTreeSet<ClusterNodeIdentity>) {
        if let Self::LiveAmong(nodes) = self {
            expected_nodes.retain(|identity| nodes.contains(identity.node_id()));
        }
    }
}

/// Why a revision barrier ended before every participant reached its revision.
#[derive(Debug)]
pub(in crate::application) enum ApplicationRevisionIncomplete {
    /// The deadline passed while these nodes had not reached the revision.
    Timeout { pending_nodes: Vec<ClusterNodeName> },
    /// A participant failed to prepare the revision, or a later one, and has not prepared it
    /// since.
    Failed {
        node: ClusterNodeName,
        failure: RuntimeApplicationFailure,
    },
}

impl ApplicationRevisionIncomplete {
    /// The runtime error of a barrier for preparing runtime revision `revision`.
    pub(in crate::application) fn preparation_error(
        self,
        revision: u64,
    ) -> Report<crate::runtime::RuntimeError> {
        match self {
            Self::Timeout { pending_nodes } => {
                Report::new(crate::runtime::RuntimeError::RuntimeRevisionPreparation {
                    revision,
                    pending_nodes,
                })
            }
            Self::Failed { node, failure } => Self::failed_error(revision, node, failure),
        }
    }

    /// The runtime error of a barrier for runtime revision `revision` becoming ready.
    pub(in crate::application) fn readiness_error(
        self,
        revision: u64,
    ) -> Report<crate::runtime::RuntimeError> {
        match self {
            Self::Timeout { pending_nodes } => {
                Report::new(crate::runtime::RuntimeError::RuntimeRevisionReadiness {
                    revision,
                    pending_nodes,
                })
            }
            Self::Failed { node, failure } => Self::failed_error(revision, node, failure),
        }
    }

    fn failed_error(
        revision: u64,
        node: ClusterNodeName,
        failure: RuntimeApplicationFailure,
    ) -> Report<crate::runtime::RuntimeError> {
        let RuntimeApplicationFailure {
            revision: failed_revision,
            reason,
        } = failure;
        Report::new(crate::runtime::RuntimeError::RuntimeRevisionFailed {
            revision,
            node,
            failed_revision,
            reason,
        })
    }
}

/// What one live process incarnation answered about its HTTPS listener.
struct ProbedHttpsListener {
    identity: ClusterNodeIdentity,
    installation: HttpsListenerInstallation,
}

/// Asks every expected incarnation where its HTTPS listener stands against `revision`. The local
/// incarnation answers in process; a remote incarnation that cannot be reached, or that answers
/// under another identity, is still pending.
async fn probe_https_listeners(
    interconnect: &Transport,
    certificates: &HttpsListenerCertificates,
    expected_nodes: &BTreeSet<ClusterNodeIdentity>,
    local_identity: &ClusterNodeIdentity,
    revision: u64,
) -> Vec<ProbedHttpsListener> {
    let mut probes = FuturesUnordered::new();
    for expected_identity in expected_nodes {
        let expected_identity = expected_identity.clone();
        let is_local = &expected_identity == local_identity;
        let interconnect = interconnect.clone();
        let certificates = certificates.clone();
        probes.push(async move {
            if is_local {
                let installation = certificates.installation(revision).await;
                return ProbedHttpsListener {
                    identity: expected_identity,
                    installation,
                };
            }
            let response = interconnect
                .request(
                    expected_identity.node_id(),
                    HttpsListenerInstallationRequest { revision },
                )
                .await;
            let installation = match response {
                Ok(response) if response.identity == expected_identity => response.installation,
                Ok(_) => HttpsListenerInstallation::Pending,
                Err(error) => {
                    Err::<(), _>(error).reported("observe HTTPS listener installation");
                    HttpsListenerInstallation::Pending
                }
            };
            ProbedHttpsListener {
                identity: expected_identity,
                installation,
            }
        });
    }

    let mut probed = Vec::new();
    while let Some(listener) = probes.next().await {
        nervix_primitives::task::consume_budget().await;
        probed.push(listener);
    }
    probed
}

/// What a revision barrier on one node reads: the leadership and availability view it observes,
/// the exchanges its node keeps open with other nodes, and the application progress it records and
/// holds.
pub(in crate::application) struct BarrierNode<'a, L = Observer, A = ClusterHandle> {
    pub(in crate::application) leadership: &'a L,
    pub(in crate::application) availability: &'a A,
    pub(in crate::application) exchanges: &'a CompletionExchanges,
    pub(in crate::application) progress: &'a ApplicationProgressState,
}

impl<L, A> Clone for BarrierNode<'_, L, A> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<L, A> Copy for BarrierNode<'_, L, A> {}

/// What a barrier waits for: `revision` in `phase`, on `participants`.
#[derive(Clone, Copy)]
struct RevisionTarget<'a> {
    revision: u64,
    phase: ApplicationRevisionPhase,
    participants: ApplicationRevisionParticipants<'a>,
}

enum RevisionWait<'a> {
    /// Reports an application failure or the nodes still pending when the caller's deadline passes.
    ReportIncomplete {
        pending_nodes: &'a mut Vec<ClusterNodeName>,
    },
    /// Observes readiness for a session's availability notice, through application failures.
    UntilReady,
}

/// What the records a barrier followed answered about its revision: the incarnations that reached
/// it, and those that failed to prepare it. A phase only advances, so an incarnation that reached
/// the revision stays complete after the barrier stops following its record.
#[derive(Default)]
struct FollowedOutcomes {
    completed: BTreeSet<ClusterNodeIdentity>,
    failed: BTreeMap<ClusterNodeIdentity, RuntimeApplicationFailure>,
}

impl RevisionTarget<'_> {
    /// Evaluates one pass over the participants a leader view named: the incarnations that have not
    /// reached the revision, empty once every participant has. A participant completes through
    /// `local`, this node's own record, through the progress the leader held for it, or through its
    /// `followed` record. Bounded requests also report a pending participant's application failure.
    fn evaluate(
        &self,
        participants: CompletionParticipants,
        local: &ApplicationProgress,
        followed: &BTreeMap<ClusterNodeIdentity, ApplicationProgress>,
        outcomes: &mut FollowedOutcomes,
        wait: &RevisionWait<'_>,
    ) -> Result<BTreeSet<ClusterNodeIdentity>, ApplicationRevisionIncomplete> {
        let CompletionParticipants {
            peers: mut expected,
            progress: held,
        } = participants;
        self.participants.retain(&mut expected);
        outcomes
            .completed
            .retain(|identity| expected.contains(identity));
        outcomes
            .failed
            .retain(|identity, _| expected.contains(identity));
        for (identity, record) in followed {
            if identity == &local.identity || !expected.contains(identity) {
                continue;
            }
            if self.phase.is_complete(record, self.revision) {
                outcomes.completed.insert(identity.clone());
                continue;
            }
            if let RevisionWait::ReportIncomplete { .. } = wait
                && let Some(failure) = self.phase.failure(record, self.revision)
            {
                outcomes.failed.insert(identity.clone(), failure.clone());
            }
        }

        let mut completed = BTreeSet::new();
        if self.phase.is_complete(local, self.revision) {
            completed.insert(local.identity.clone());
        }
        let mut held_by_identity = BTreeMap::new();
        for progress in &held {
            if progress.identity == local.identity {
                continue;
            }
            if self.phase.is_complete(progress, self.revision) {
                completed.insert(progress.identity.clone());
            }
            held_by_identity.insert(progress.identity.clone(), progress);
        }
        completed.extend(outcomes.completed.iter().cloned());
        let mut pending = BTreeSet::new();
        for identity in expected {
            if !completed.contains(&identity) {
                pending.insert(identity);
            }
        }

        if let RevisionWait::UntilReady = wait {
            return Ok(pending);
        }
        // A bounded request reports why a participant failed. A participant retries on its own.
        for identity in &pending {
            let failure = if identity == &local.identity {
                self.phase.failure(local, self.revision).cloned()
            } else {
                match held_by_identity.get(identity) {
                    Some(progress) => self.phase.failure(progress, self.revision).cloned(),
                    None => None,
                }
            };
            let failure = match failure {
                Some(failure) => Some(failure),
                None => outcomes.failed.get(identity).cloned(),
            };
            if let Some(failure) = failure {
                return Err(ApplicationRevisionIncomplete::Failed {
                    node: identity.node_id().clone(),
                    failure,
                });
            }
        }
        Ok(pending)
    }
}

/// Waits until every required live incarnation reached `revision` in `phase`, or `deadline`.
///
/// A required incarnation completes through its own record on this node, through the progress the
/// leader holds for it, or through its record, which this node's exchanges follow while the barrier
/// waits for it, unless it is the leader's, which the leader's view carries. The barrier registers for every input before it reads any of them, and then waits
/// for one of them to change or for its deadline, its only timer: an advance or a report on this
/// node, an answer of its node's exchanges, a change of its availability view, or a change of its
/// leadership, an election included.
pub(in crate::application) async fn wait_for_application_revision<L, A>(
    barrier_node: BarrierNode<'_, L, A>,
    revision: u64,
    phase: ApplicationRevisionPhase,
    participants: ApplicationRevisionParticipants<'_>,
    deadline: nervix_primitives::time::Instant,
) -> Result<(), ApplicationRevisionIncomplete>
where
    L: ObservedLeadership,
    A: ObservedAvailability,
{
    let target = RevisionTarget {
        revision,
        phase,
        participants,
    };
    let mut pending_nodes = Vec::new();
    let waited = nervix_primitives::declare_timer!(
        deadline,
        "Bounds the wait by the operation's deadline",
        nervix_primitives::time::timeout_at(
            deadline,
            barrier_node.wait(
                target,
                RevisionWait::ReportIncomplete {
                    pending_nodes: &mut pending_nodes,
                }
            )
        )
    )
    .await;
    match waited {
        Ok(completed) => completed,
        Err(_elapsed) => Err(ApplicationRevisionIncomplete::Timeout { pending_nodes }),
    }
}

impl<L: ObservedLeadership, A: ObservedAvailability> BarrierNode<'_, L, A> {
    /// Waits for every live participant to make `revision` or a newer revision ready. A failed
    /// participant stays pending until its progress advances or it leaves the live set.
    pub(in crate::application) async fn wait_until_runtime_revision_ready(self, revision: u64) {
        let target = RevisionTarget {
            revision,
            phase: ApplicationRevisionPhase::RuntimeReady,
            participants: ApplicationRevisionParticipants::EveryLiveNode,
        };
        self.wait(target, RevisionWait::UntilReady)
            .await
            .assured("the readiness watch returns only once every live participant is ready");
    }

    /// Follows application progress to the target. A bounded request records its pending nodes
    /// for the deadline to report, or the leader or local node while their view is unavailable.
    async fn wait(
        self,
        target: RevisionTarget<'_>,
        mut wait: RevisionWait<'_>,
    ) -> Result<(), ApplicationRevisionIncomplete> {
        let local_identity = self.progress.identity();
        let mut observer = self.progress.observer();
        let mut leadership = self.leadership.watch();
        let mut follow = self.exchanges.follow();
        let mut outcomes = FollowedOutcomes::default();
        let mut leadership_published = true;
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut availability = self.availability.watch().await;
            let local_progress = observer.observe();
            let followed = follow.observe();
            match self.view(&leadership, &followed, &local_identity).await {
                Some(CompletionView {
                    tenure,
                    participants,
                }) => {
                    let pending = target.evaluate(
                        participants,
                        &local_progress,
                        &followed.records,
                        &mut outcomes,
                        &wait,
                    )?;
                    if pending.is_empty() {
                        if leadership.tenure().as_ref() == Some(&tenure) {
                            return Ok(());
                        }
                        // The tenure the pass read ended meanwhile: its change ends the wait below.
                    } else {
                        if let RevisionWait::ReportIncomplete { pending_nodes } = &mut wait {
                            **pending_nodes = pending
                                .iter()
                                .map(|identity| identity.node_id().clone())
                                .collect();
                        }
                        // The leader's view carries the leader's own record and answers each
                        // change of it, over the link a record exchange with the leader would
                        // take, so the leader's record is followed through the view alone.
                        let mut followed = pending;
                        followed.retain(|identity| identity.node_id() != tenure.leader_id());
                        follow.follow_remote_records(followed, &local_identity);
                    }
                }
                None => {
                    if let RevisionWait::ReportIncomplete { pending_nodes } = &mut wait {
                        let waiting_on = match leadership.tenure() {
                            Some(tenure) => tenure.leader_id().clone(),
                            None => local_identity.node_id().clone(),
                        };
                        **pending_nodes = vec![waiting_on];
                    }
                }
            }
            nervix_primitives::select! {
                () = observer.changed() => {}
                () = availability.changed() => {}
                () = follow.changed() => {}
                changed = leadership.changed(), if leadership_published => {
                    leadership_published = changed;
                }
            }
        }
    }

    /// The participants a pass reads and the tenure it reads them under: this node's own view while
    /// it leads, and otherwise the view its exchange holds from the leader of the tenure it
    /// observes. Absent while it knows no leader, until that leader answers, and once the tenure
    /// changed while the pass read.
    async fn view(
        &self,
        leadership: &L::Watch,
        followed: &Followed,
        local_identity: &ClusterNodeIdentity,
    ) -> Option<CompletionView> {
        let tenure = leadership.tenure()?;
        if tenure.leader_id() == local_identity.node_id() {
            let mut peers = self.availability.live().await;
            peers.insert(local_identity.clone());
            if leadership.tenure().as_ref() != Some(&tenure) {
                return None;
            }
            let progress = self.progress.progress_of(&peers);
            return Some(CompletionView {
                tenure,
                participants: CompletionParticipants { peers, progress },
            });
        }
        let held = followed.view.as_ref()?;
        if held.tenure != tenure {
            return None;
        }
        let participants = accepted_completion_participants(
            held.response.clone(),
            tenure.leader_id(),
            tenure.term(),
            local_identity,
        )?;
        Some(CompletionView {
            tenure,
            participants,
        })
    }
}

#[derive(Debug, Error)]
pub(in crate::application) enum CompletionError {
    #[error(
        "timed out waiting for authoritative revision {revision} to become visible on nodes \
         {pending_nodes:?}"
    )]
    Visibility {
        revision: u64,
        pending_nodes: Vec<ClusterNodeName>,
    },
    #[error(
        "cannot represent a completion deadline from node-unavailability timeout \
         {node_unavailability_timeout:?} and propagation bound {propagation_bound:?}"
    )]
    DeadlineOverflow {
        node_unavailability_timeout: std::time::Duration,
        propagation_bound: std::time::Duration,
    },
    /// The reason is the failing node's own description, because the installation ran inside that
    /// node's listener.
    #[error(
        "failed to install the HTTPS listener TLS configuration on node '{node}' for runtime \
         revision {revision}: {reason}"
    )]
    HttpsListenerInstallation {
        node: ClusterNodeName,
        revision: u64,
        reason: String,
    },
    #[error(
        "timed out waiting for the HTTPS listener TLS configuration of runtime revision \
         {revision} on nodes {pending_nodes:?}"
    )]
    HttpsListenerPending {
        revision: u64,
        pending_nodes: Vec<ClusterNodeName>,
    },
}

impl CompletionError {
    /// Whether the failure only says that some live node had not applied an authoritative revision
    /// by the barrier's deadline, which the change that committed the revision waits out with
    /// another round instead of failing. Every other failure, the deadline that cannot be
    /// represented included, ends the change that waits: a round that never waited would begin the
    /// next one at once, again and again.
    pub(in crate::application) fn waits_for_visibility(&self) -> bool {
        matches!(self, Self::Visibility { .. })
    }
}

impl SessionServiceImpl {
    /// When a completion barrier started now stops waiting: a node that cannot answer leaves the
    /// live set within the node-unavailability timeout, and a live node answers within the
    /// propagation bound.
    fn completion_deadline(
        &self,
    ) -> Result<nervix_primitives::time::Instant, Report<CompletionError>> {
        let readiness_propagation_bound = self
            .cluster_parameters()
            .runtime_readiness_propagation_bound();
        let node_unavailability_timeout = self.inner.cluster.node_unavailability_timeout();
        let overflow = CompletionError::DeadlineOverflow {
            node_unavailability_timeout,
            propagation_bound: readiness_propagation_bound,
        };
        let Some(wait_budget) =
            node_unavailability_timeout.checked_add(readiness_propagation_bound)
        else {
            return Err(Report::new(overflow));
        };
        let Some(deadline) = nervix_primitives::time::Instant::now().checked_add(wait_budget)
        else {
            return Err(Report::new(overflow));
        };
        Ok(deadline)
    }

    pub(in crate::application) async fn wait_for_authoritative_visibility(
        &self,
    ) -> Result<(), Report<CompletionError>> {
        let revision = self.inner.consensus.current_revision().await;
        self.wait_for_authoritative_revision(revision).await
    }

    /// What this node's revision barriers read.
    pub(in crate::application) fn barrier_node(&self) -> BarrierNode<'_> {
        BarrierNode {
            leadership: &*self.inner.consensus,
            availability: &*self.inner.cluster,
            exchanges: &self.inner.completion_exchanges,
            progress: &self.inner.application_progress,
        }
    }

    /// Waits until every live incarnation applied `revision`, a revision this node has applied.
    pub(in crate::application) async fn wait_for_authoritative_revision(
        &self,
        revision: u64,
    ) -> Result<(), Report<CompletionError>> {
        let deadline = self.completion_deadline()?;

        let applied = wait_for_application_revision(
            self.barrier_node(),
            revision,
            ApplicationRevisionPhase::Authoritative,
            ApplicationRevisionParticipants::EveryLiveNode,
            deadline,
        )
        .await;
        let Err(incomplete) = applied else {
            return Ok(());
        };
        let pending_nodes = match incomplete {
            ApplicationRevisionIncomplete::Timeout { pending_nodes } => pending_nodes,
            // An authoritative revision fails at no runtime, so its barrier names a node only as
            // one that has not applied it.
            ApplicationRevisionIncomplete::Failed { node, .. } => vec![node],
        };
        Err(Report::new(CompletionError::Visibility {
            revision,
            pending_nodes,
        }))
    }

    /// Waits until the HTTPS listener of every live process incarnation installed the TLS VHOSTs
    /// of `revision` or of a later runtime revision. The first incarnation that reports a failed
    /// installation ends the wait with that failure.
    pub(in crate::application) async fn wait_for_https_listener_installation(
        &self,
        revision: u64,
    ) -> Result<(), Report<CompletionError>> {
        let deadline = self.completion_deadline()?;
        let local_identity = self.inner.application_progress.identity();

        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(CompletionView {
                tenure,
                participants:
                    CompletionParticipants {
                        peers: expected_nodes,
                        ..
                    },
            }) = completion_view(
                &self.inner.cluster,
                &self.inner.consensus,
                &self.inner.interconnect,
                &self.inner.application_progress,
                &local_identity,
            )
            .await
            else {
                if nervix_primitives::time::Instant::now() >= deadline {
                    let pending_node = match self.inner.consensus.current_leader_tenure() {
                        Some(tenure) => tenure.leader_id().clone(),
                        None => local_identity.node_id().clone(),
                    };
                    return Err(Report::new(CompletionError::HttpsListenerPending {
                        revision,
                        pending_nodes: vec![pending_node],
                    }));
                }
                nervix_primitives::expect_lint!(nervix::undeclared_timer, "HTTPS installation wait has no leader view. plain sleep, no other wake. https://app.clickup.com/t/86bd9grhd", nervix_primitives::time::sleep(self.inner.raft_timings.heartbeat_interval())).await;
                continue;
            };
            let probed = probe_https_listeners(
                &self.inner.interconnect,
                &self.inner.https_certificates,
                &expected_nodes,
                &local_identity,
                revision,
            )
            .await;

            let mut pending_nodes = Vec::new();
            for listener in probed {
                match listener.installation {
                    HttpsListenerInstallation::Installed { .. } => {}
                    HttpsListenerInstallation::Failed {
                        revision: failed_revision,
                        reason,
                    } => {
                        return Err(Report::new(CompletionError::HttpsListenerInstallation {
                            node: listener.identity.node_id().clone(),
                            revision: failed_revision,
                            reason,
                        }));
                    }
                    HttpsListenerInstallation::Pending => {
                        pending_nodes.push(listener.identity.node_id().clone());
                    }
                }
            }
            if pending_nodes.is_empty() {
                if self.inner.consensus.current_leader_tenure().as_ref() == Some(&tenure) {
                    return Ok(());
                }
                continue;
            }
            if nervix_primitives::time::Instant::now() >= deadline {
                pending_nodes.sort();
                return Err(Report::new(CompletionError::HttpsListenerPending {
                    revision,
                    pending_nodes,
                }));
            }
            nervix_primitives::select! {
                biased;
                _ = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", nervix_primitives::time::sleep_until(deadline)) => {}
                _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Asks each live node again on every heartbeat for confirmation of the HTTPS installation. https://app.clickup.com/t/86bd9grhd", nervix_primitives::time::sleep(self.inner.raft_timings.heartbeat_interval())) => {}
            }
        }
    }

    pub(in crate::application) async fn wait_for_runtime_revision(
        &self,
        revision: u64,
    ) -> Result<(), Report<crate::runtime::RuntimeError>> {
        let readiness_propagation_bound = self
            .cluster_parameters()
            .runtime_readiness_propagation_bound();
        let node_unavailability_timeout = self.inner.cluster.node_unavailability_timeout();
        let Some(wait_budget) =
            node_unavailability_timeout.checked_add(readiness_propagation_bound)
        else {
            return Err(Report::new(
                crate::runtime::RuntimeError::RuntimeRevisionReadinessDeadlineOverflow {
                    node_unavailability_timeout,
                    readiness_propagation_bound,
                },
            ));
        };
        let Some(deadline) = nervix_primitives::time::Instant::now().checked_add(wait_budget)
        else {
            return Err(Report::new(
                crate::runtime::RuntimeError::RuntimeRevisionReadinessDeadlineOverflow {
                    node_unavailability_timeout,
                    readiness_propagation_bound,
                },
            ));
        };

        wait_for_application_revision(
            self.barrier_node(),
            revision,
            ApplicationRevisionPhase::RuntimeReady,
            ApplicationRevisionParticipants::EveryLiveNode,
            deadline,
        )
        .await
        .map_err(|incomplete| incomplete.readiness_error(revision))
    }

    /// Holds a wait for a committed change between two of its rounds, after a round whose barriers
    /// waited out their whole budget, while a test armed that pause on this node.
    pub(in crate::application) async fn pause_between_completion_rounds_if_armed(&self) {
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .fault_injection()
            .pause_completion_round_if_armed(self.inner.consensus.local_node_id())
            .await;
    }
}

#[cfg(feature = "testing")]
impl SessionServiceImpl {
    /// Answers the scenario's application progress queries from this node. A query for another
    /// node goes over the interconnect, as this node's revision barriers query it; a query for this
    /// node answers what its revision-query handler answers.
    pub(in crate::application) fn register_application_progress_test_queries(
        &self,
        fault_injection: &crate::fault_injection::FaultInjection,
        shutdown: nervix_primitives::sync::CancellationToken,
    ) {
        use nervix_recovery::NoReceiver as _;

        let local_node = self.inner.consensus.local_node_id().clone();
        let mut queries = fault_injection.register_application_progress_queries(local_node.clone());
        let service = self.clone();
        self.inner.service_tasks.spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let query = nervix_primitives::select! {
                    _ = shutdown.cancelled() => break,
                    query = queries.recv() => query,
                };
                let Some(query) = query else {
                    break;
                };
                let answer = service
                    .answer_application_progress_test_query(&local_node, query.target)
                    .await;
                query
                    .response
                    .send(answer)
                    .means_peer_left("application progress test query");
            }
        });
    }

    async fn answer_application_progress_test_query(
        &self,
        local_node: &ClusterNodeName,
        target: ClusterNodeName,
    ) -> error_stack::Result<
        ApplicationProgress,
        crate::fault_injection::ApplicationProgressQueryError,
    > {
        use error_stack::ResultExt as _;

        if &target == local_node {
            return Ok(self.inner.application_progress.local());
        }
        let failed = crate::fault_injection::ApplicationProgressQueryError::Query {
            querier: local_node.clone(),
            target: target.clone(),
        };
        // The scenario reads the record as it is now, so the query holds none.
        self.inner
            .interconnect
            .request(&target, ApplicationRevisionRequest { held: None })
            .await
            .change_context(failed)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, time::Duration};

    use meticulous::ResultExt as _;
    use nervix_interconnect::{
        ApplicationCompletionPeersResponse, ApplicationProgress, ApplicationProgressPhase,
    };
    use nervix_models::{
        ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, ClusterSchedule,
    };

    use super::{
        super::test_fixtures::{TestService, build_test_service},
        ApplicationRevisionIncomplete, ApplicationRevisionParticipants, ApplicationRevisionPhase,
        CompletionError, CompletionParticipants, accepted_completion_participants,
        wait_for_application_revision,
    };

    /// Only an authoritative revision some live node had not applied by the barrier's deadline is
    /// waited out with another round. A deadline that cannot be represented returns before any
    /// wait, so it ends the change, as an HTTPS listener's failed or pending installation does.
    #[test]
    fn only_a_revision_some_node_had_not_applied_by_the_deadline_is_waited_out() {
        let node = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let visibility = CompletionError::Visibility {
            revision: 7,
            pending_nodes: vec![node.clone()],
        };
        let overflow = CompletionError::DeadlineOverflow {
            node_unavailability_timeout: Duration::MAX,
            propagation_bound: Duration::from_secs(1),
        };
        let failed = CompletionError::HttpsListenerInstallation {
            node: node.clone(),
            revision: 7,
            reason: "the certificate did not load".to_string(),
        };
        let pending = CompletionError::HttpsListenerPending {
            revision: 7,
            pending_nodes: vec![node],
        };
        assert!(visibility.waits_for_visibility());
        assert!(!overflow.waits_for_visibility());
        assert!(!failed.waits_for_visibility());
        assert!(!pending.waits_for_visibility());
    }

    #[test]
    fn completion_peers_require_the_current_leader_and_include_the_local_incarnation() {
        let leader = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-1").assured("the test node name is valid"),
            ClusterNodeIncarnation::new(7),
        );
        let local = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-2").assured("the test node name is valid"),
            ClusterNodeIncarnation::new(9),
        );
        let retired = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-3").assured("the test node name is valid"),
            ClusterNodeIncarnation::new(4),
        );
        let leader_progress = ApplicationProgress {
            runtime_prepared: Some(6),
            ..ApplicationProgress::new(leader.clone())
        };
        let response = ApplicationCompletionPeersResponse {
            leader: leader.clone(),
            term: 12,
            peers: vec![leader.clone()],
            progress: vec![
                leader_progress.clone(),
                ApplicationProgress::new(retired.clone()),
            ],
        };
        assert_eq!(
            accepted_completion_participants(response.clone(), leader.node_id(), 12, &local),
            Some(CompletionParticipants {
                peers: BTreeSet::from([leader.clone(), local.clone()]),
                progress: vec![leader_progress],
            }),
            "the leader's held progress for an incarnation it does not name is dropped",
        );
        assert_eq!(
            accepted_completion_participants(response.clone(), leader.node_id(), 13, &local),
            None,
            "another Raft term cannot choose this barrier's participants",
        );
        assert_eq!(
            accepted_completion_participants(response.clone(), local.node_id(), 12, &local),
            None,
            "another Raft leader cannot choose this barrier's participants",
        );
        assert_eq!(
            accepted_completion_participants(
                ApplicationCompletionPeersResponse {
                    peers: Vec::new(),
                    ..response
                },
                leader.node_id(),
                12,
                &local,
            ),
            None,
            "the leader must include its own current incarnation",
        );
    }

    #[nervix_primitives::test]
    async fn a_barrier_among_named_nodes_waits_for_them_and_for_no_other_live_node() {
        let bound = Duration::from_secs(30);
        let TestService { service, path, .. } =
            nervix_primitives::time::timeout(bound, build_test_service(false))
                .await
                .assured("the revision barrier fixture starts within its test deadline");
        let barrier_node = service.barrier_node();
        let local = service.inner.application_progress.identity();
        let named = BTreeSet::from([local.node_id().clone()]);
        let elsewhere = BTreeSet::from([
            ClusterNodeName::parse("node-elsewhere").assured("the test node name is valid")
        ]);
        // The only live node has prepared no revision this far ahead, and every barrier below is
        // already past its deadline, so a barrier that waits for that node ends pending on it.
        let revision = 1_000;
        let elapsed = nervix_primitives::time::Instant::now();

        let unnamed = wait_for_application_revision(
            barrier_node,
            revision,
            ApplicationRevisionPhase::RuntimePrepared,
            ApplicationRevisionParticipants::LiveAmong(&elsewhere),
            elapsed,
        )
        .await;
        assert!(
            unnamed.is_ok(),
            "a live node the barrier does not name cannot hold it"
        );

        let Err(named_timeout) = wait_for_application_revision(
            barrier_node,
            revision,
            ApplicationRevisionPhase::RuntimePrepared,
            ApplicationRevisionParticipants::LiveAmong(&named),
            elapsed,
        )
        .await
        else {
            panic!("a named live node that has not prepared the revision must hold the barrier");
        };
        let ApplicationRevisionIncomplete::Timeout { pending_nodes } = named_timeout else {
            panic!("a named live node that has not prepared the revision holds it to its deadline");
        };
        assert_eq!(pending_nodes, vec![local.node_id().clone()]);

        let Err(every_timeout) = wait_for_application_revision(
            barrier_node,
            revision,
            ApplicationRevisionPhase::RuntimePrepared,
            ApplicationRevisionParticipants::EveryLiveNode,
            elapsed,
        )
        .await
        else {
            panic!("a barrier over every live node must wait for the local node");
        };
        let ApplicationRevisionIncomplete::Timeout { pending_nodes } = every_timeout else {
            panic!("a local node that has not prepared the revision holds it to its deadline");
        };
        assert_eq!(pending_nodes, vec![local.node_id().clone()]);

        service
            .inner
            .application_progress
            .advance(ApplicationProgressPhase::RuntimePrepared, revision);
        let prepared = wait_for_application_revision(
            barrier_node,
            revision,
            ApplicationRevisionPhase::RuntimePrepared,
            ApplicationRevisionParticipants::LiveAmong(&named),
            elapsed,
        )
        .await;
        assert!(
            prepared.is_ok(),
            "the named node prepared the revision, so the barrier completes"
        );

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }

    #[nervix_primitives::test]
    async fn the_https_listener_barrier_waits_until_the_listener_installs_the_revision() {
        let bound = Duration::from_secs(30);
        let TestService { service, path, .. } =
            nervix_primitives::time::timeout(bound, build_test_service(false))
                .await
                .assured("the listener barrier fixture starts within its test deadline");
        let certificates = service.inner.https_certificates.clone();
        let mut barrier = Box::pin(service.wait_for_https_listener_installation(4));

        assert!(
            futures_util::poll!(barrier.as_mut()).is_pending(),
            "no listener installed revision 4 yet"
        );
        nervix_primitives::time::timeout(
            bound,
            certificates.install(4, &ClusterSchedule::default()),
        )
        .await
        .assured("the listener installs within its test deadline")
        .expect("a runtime state without TLS VHOSTs installs");
        nervix_primitives::time::timeout(bound, barrier)
            .await
            .assured("the listener barrier completes within its test deadline")
            .expect("the barrier completes once the listener installed revision 4");

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }
}
