//! Run-bound scheduler admission requests and decisions in Raft consensus.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Submitting and committing run-bound admission requests, validating and committing
//!   scheduler admission decisions against the exact node run, leader tenure, placement
//!   generation, and move phase, invalidating grants when a run is replaced, fenced, or recorded
//!   lost, and waking waiting nodes event-driven when their matching decision commits.
//! - **Depends on.** Membership, committed node records, node losses, schedule unit records,
//!   replicated records, and interconnect command forwarding to the leader.
//! - **Must not know.** Scheduling heuristics, gossip probes, or runtime graph activation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns replicated run-admission requests and decisions"
    )
)]

use nervix_models::{
    AuthorizedUnitAssignment, AuthorizedUnitRole, CommittedRunAdmissionRequest,
    ProposeRunAdmissionDecision, ProposeRunAdmissionRequest, RunAdmissionBasis,
    RunAdmissionDecision, RunAdmissionId, authorize_primary_under_move,
    validate_run_admission_boundaries,
};

use super::*;
use crate::records::StoredUnder;

/// Why a run-admission request or scheduler decision was refused by the replicated state machine.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    Error,
)]
pub enum RunAdmissionRefusal {
    #[error("the leader that issued the admission decision no longer leads")]
    AnotherLeader,
    #[error("the node is not a committed cluster member")]
    NotMember,
    #[error("the node has no committed node record")]
    RunNotRecorded,
    #[error("the run is superseded or fenced by a newer incarnation")]
    RunSupersededOrFenced,
    #[error("the run is currently recorded lost")]
    RunRecordedLost,
    #[error("no matching pending admission request exists for this run and log index")]
    RequestMissingOrMismatched,
    #[error("placement or ownership inputs changed before the admission decision committed")]
    InputsChanged,
    #[error("admission decision basis or log-index ordering is invalid")]
    InvalidBasisOrder,
    #[error(
        "admission decision authorizes a unit inconsistent with committed placement or move phase"
    )]
    InvalidUnitAssignment,
    #[error("admission request generation does not supersede an earlier decision for this run")]
    StaleGeneration,
}

/// Commit-time fence checked by Raft before applying a scheduler [`RunAdmissionDecision`].
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RunAdmissionDecisionFence {
    pub leader_tenure: LeaderTenure,
    pub expected_placement_generation: u64,
    pub expected_runtime_revision: u64,
    pub expected_node_record_revision: u64,
}

impl StoredUnder<ClusterNodeName> for CommittedRunAdmissionRequest {
    fn is_stored_under(&self, node: &ClusterNodeName) -> bool {
        self.admission.run.node_id() == node
    }
}

impl StoredUnder<ClusterNodeName> for RunAdmissionDecision {
    fn is_stored_under(&self, node: &ClusterNodeName) -> bool {
        self.admission.run.node_id() == node
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
struct RunAdmissionRequestAnnouncement {
    request: ProposeRunAdmissionRequest,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
enum RunAdmissionRequestAnnouncementReply {
    Committed { request_log_index: u64 },
    Refused(ConsensusConflict),
    Retry,
    SenderMismatch,
}

impl nervix_interconnect::InterconnectRequest for RunAdmissionRequestAnnouncement {
    type Response = RunAdmissionRequestAnnouncementReply;
    const NAME: &'static str = "consensus.request_run_admission";
    const CLASS: nervix_interconnect::PoolClass = nervix_interconnect::PoolClass::Commands;
}

impl Consensus {
    pub(super) fn register_run_admission_request_handler(
        &self,
    ) -> Result<(), Report<HandlerRegistrationError>> {
        let proposer = self.proposer();
        self.inner
            .interconnect
            .register_handler::<RunAdmissionRequestAnnouncement, _, _>(
                move |context, announcement| {
                    let proposer = proposer.clone();
                    async move {
                        if announcement.request.admission.run.node_id() != context.peer_node_id() {
                            return RunAdmissionRequestAnnouncementReply::SenderMismatch;
                        }
                        match proposer
                            .write_run_admission_request(announcement.request)
                            .await
                        {
                            Ok(response) => match response.data {
                                ConsensusResponse::Applied => {
                                    let request_log_index = match proposer
                                        .run_admission_request(context.peer_node_id())
                                    {
                                        Some(committed) => committed.request_log_index,
                                        None => response.log_id.index,
                                    };
                                    RunAdmissionRequestAnnouncementReply::Committed {
                                        request_log_index,
                                    }
                                }
                                ConsensusResponse::Conflict(conflict) => {
                                    RunAdmissionRequestAnnouncementReply::Refused(conflict)
                                }
                                ConsensusResponse::Transaction(_)
                                | ConsensusResponse::OrphanedPauseRecovery(_) => {
                                    unreachable!(
                                        "run admission request returns only its own applied or \
                                         conflict response"
                                    )
                                }
                            },
                            Err(error) => {
                                debug!(
                                    error = %format_args!("{error:#}"),
                                    "run admission request will retry against the current leader"
                                );
                                RunAdmissionRequestAnnouncementReply::Retry
                            }
                        }
                    }
                },
            )
    }
}

/// Records a node's request for a fresh run-bound scheduler admission decision.
pub(super) fn request(
    state: &mut StateMachineData,
    proposed: &ProposeRunAdmissionRequest,
) -> AppliedConsensusCommand {
    let run = &proposed.admission.run;
    let node = run.node_id();
    if !state
        .last_membership
        .membership()
        .nodes()
        .any(|(member, _)| member == node)
    {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::NotMember,
        });
    }
    if let Some(fence) = state.node_admission_fences.get(node)
        && run.incarnation() <= *fence
    {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::RunSupersededOrFenced,
        });
    }
    let Some(committed_record) = state.node_records.get(node) else {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::RunNotRecorded,
        });
    };
    if committed_record.record.identity() != run {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::RunSupersededOrFenced,
        });
    }
    let node_record_revision = committed_record.revision;

    // A request for a generation already answered by a committed decision for this exact run is
    // stale; a new admission within the same run must use a strictly higher generation.
    if let Some(existing_decision) = state.run_admission_decisions.get(node)
        && existing_decision.admission.run == *run
        && proposed.admission.generation <= existing_decision.admission.generation
    {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::StaleGeneration,
        });
    }

    // Re-submitting the exact same pending admission request is idempotent and preserves the
    // original `request_log_index` so a decision already in flight for it remains valid.
    if let Some(pending) = state.run_admission_requests.get(node)
        && pending.admission == proposed.admission
    {
        return AppliedConsensusCommand::applied(StateMachineChanges::default());
    }

    let request_log_index = match &state.last_applied_log_id {
        Some(log_id) => log_id.index,
        None => 0,
    };
    // A new admission generation within the same process invalidates any earlier decision held for
    // this node until the scheduler explicitly decides the new request.
    state.run_admission_decisions.remove(node);
    state.run_admission_requests.insert(
        node.clone(),
        CommittedRunAdmissionRequest {
            admission: proposed.admission.clone(),
            strict_read_log_index: proposed.strict_read_log_index,
            request_log_index,
            node_record_revision,
        },
    );
    AppliedConsensusCommand::applied(StateMachineChanges {
        placement_changed: true,
        ..StateMachineChanges::default()
    })
}

/// Validates and commits a leader scheduler's [`RunAdmissionDecision`].
pub(super) fn commit_decision(
    state: &mut StateMachineData,
    fence: &RunAdmissionDecisionFence,
    proposed: &ProposeRunAdmissionDecision,
    context: AppliedEntryContext,
) -> AppliedConsensusCommand {
    if context.leader_term != fence.leader_tenure.term {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::AnotherLeader,
        });
    }
    if state.placement_generation != fence.expected_placement_generation
        || state.runtime_revision != fence.expected_runtime_revision
        || proposed.placement_generation != state.placement_generation
        || proposed.runtime_revision != state.runtime_revision
    {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::InputsChanged,
        });
    }
    let run = &proposed.admission.run;
    let node = run.node_id();
    if !state
        .last_membership
        .membership()
        .nodes()
        .any(|(member, _)| member == node)
    {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::NotMember,
        });
    }
    if let Some(fenced_inc) = state.node_admission_fences.get(node)
        && run.incarnation() <= *fenced_inc
    {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::RunSupersededOrFenced,
        });
    }
    let Some(committed_record) = state.node_records.get(node) else {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::RunNotRecorded,
        });
    };
    if committed_record.record.identity() != run {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::RunSupersededOrFenced,
        });
    }
    if committed_record.revision != fence.expected_node_record_revision {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::InputsChanged,
        });
    }
    // A run currently recorded lost may receive only an explicit zero-unit, zero-clock-authority
    // decision so it can install the post-failover state (dropping moved-away units, holding
    // handed-over hostnames, and observing replacement clocks) without taking any placed work.
    if state.node_losses.contains_key(node)
        && (!proposed.assigned_units.is_empty() || !proposed.authorized_clock_domains.is_empty())
    {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::RunRecordedLost,
        });
    }
    let Some(pending) = state.run_admission_requests.get(node) else {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::RequestMissingOrMismatched,
        });
    };
    if pending.admission != proposed.admission
        || pending.request_log_index != proposed.request_log_index
    {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::RequestMissingOrMismatched,
        });
    }
    let decision_log_index = match &state.last_applied_log_id {
        Some(log_id) => log_id.index,
        None => 0,
    };
    let basis = RunAdmissionBasis {
        request_log_index: proposed.request_log_index,
        scheduler_basis_log_index: proposed.scheduler_basis_log_index,
        decision_log_index,
        runtime_revision: proposed.runtime_revision,
        placement_generation: proposed.placement_generation,
        leader_term: context.leader_term,
    };
    if validate_run_admission_boundaries(
        pending.admission.run.incarnation(),
        pending.admission.generation,
        pending.request_log_index,
        proposed.admission.run.incarnation(),
        proposed.admission.generation,
        basis,
    )
    .is_err()
    {
        return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
            refusal: RunAdmissionRefusal::InvalidBasisOrder,
        });
    }
    for assignment in &proposed.assigned_units {
        if !assignment_matches_committed_state(state, node, assignment) {
            return AppliedConsensusCommand::conflict(ConsensusConflict::RunAdmission {
                refusal: RunAdmissionRefusal::InvalidUnitAssignment,
            });
        }
    }
    let decision = RunAdmissionDecision {
        admission: proposed.admission.clone(),
        basis,
        assigned_units: proposed.assigned_units.clone(),
        authorized_clock_domains: proposed.authorized_clock_domains.clone(),
    };
    state.run_admission_requests.remove(node);
    state.run_admission_decisions.insert(node.clone(), decision);
    AppliedConsensusCommand::applied(StateMachineChanges {
        placement_changed: true,
        ..StateMachineChanges::default()
    })
}

/// Validates that one proposed [`AuthorizedUnitAssignment`] is consistent with the committed
/// schedule and recorded-move state at commit time.
fn assignment_matches_committed_state(
    state: &StateMachineData,
    node: &ClusterNodeName,
    assignment: &AuthorizedUnitAssignment,
) -> bool {
    match assignment.role {
        AuthorizedUnitRole::Primary {
            owner_revision,
            unit_generation,
            move_id,
            move_phase,
        } => {
            let Some(record) = state.schedule.unit(&assignment.domain, &assignment.unit) else {
                return false;
            };
            if record.owner_revision != owner_revision || record.generation != unit_generation {
                return false;
            }
            let (committed_move_id, committed_phase, is_source, is_destination) =
                match &record.moving {
                    Some(recorded) => (
                        Some(recorded.unit_move.id),
                        Some(recorded.phase),
                        &recorded.unit_move.source.node == node,
                        recorded
                            .unit_move
                            .destination
                            .as_ref()
                            .is_some_and(|dest| &dest.node == node),
                    ),
                    None => (None, None, false, false),
                };
            if move_id != committed_move_id || move_phase != committed_phase {
                return false;
            }
            authorize_primary_under_move(
                record.actual.is_primary_on(node),
                committed_phase,
                is_source,
                is_destination,
                true,
            )
        }
        AuthorizedUnitRole::Replica {
            owner_revision,
            unit_generation,
        } => {
            let Some(record) = state.schedule.unit(&assignment.domain, &assignment.unit) else {
                return false;
            };
            record.owner_revision == owner_revision
                && record.generation == unit_generation
                && record
                    .actual
                    .replica_nodes()
                    .into_iter()
                    .any(|replica| replica == node)
        }
        AuthorizedUnitRole::ServerListener => state.domains.contains_key(&assignment.domain),
    }
}

/// Ends any pending admission request and active admission decision for `node` (called when a
/// newer incarnation commits its `NodeRecord`, when the run is fenced, or when the run is recorded
/// lost).
pub(super) fn end(state: &mut StateMachineData, node: &ClusterNodeName) {
    state.run_admission_requests.remove(node);
    state.run_admission_decisions.remove(node);
}

impl Observer {
    /// Every pending run-admission request awaiting a scheduler decision.
    pub fn pending_run_admissions(
        &self,
    ) -> BTreeMap<ClusterNodeName, CommittedRunAdmissionRequest> {
        (&self.inner.store.inner.state().run_admission_requests).into()
    }

    /// The pending run-admission request for `node`, if any.
    pub fn run_admission_request(
        &self,
        node: &ClusterNodeName,
    ) -> Option<CommittedRunAdmissionRequest> {
        self.inner
            .store
            .inner
            .state()
            .run_admission_requests
            .get(node)
            .cloned()
    }

    /// The committed run-admission decision currently held for `node`, if any.
    pub fn run_admission_decision(&self, node: &ClusterNodeName) -> Option<RunAdmissionDecision> {
        self.inner
            .store
            .inner
            .state()
            .run_admission_decisions
            .get(node)
            .cloned()
    }

    /// The current monotonic placement/ownership generation in applied consensus state.
    pub fn placement_generation(&self) -> u64 {
        self.inner.store.inner.state().placement_generation
    }

    /// Waits event-driven until a committed [`RunAdmissionDecision`] matching `admission` and
    /// `request_log_index` is applied locally. Returns `None` if consensus stops or if the
    /// request is cleared without a matching decision (for example if the run was recorded lost or
    /// fenced).
    pub async fn wait_for_run_admission_decision(
        &self,
        admission: &RunAdmissionId,
        request_log_index: u64,
    ) -> Option<RunAdmissionDecision> {
        let placement = self.subscribe_placement_inputs();
        wait_for_decision(
            placement,
            || {
                self.run_admission_decision(admission.run.node_id())
                    .filter(|decision| {
                        decision
                            .authorizes_request(admission, request_log_index)
                            .is_ok()
                    })
            },
            || {
                self.run_admission_request(admission.run.node_id())
                    .is_some_and(|pending| {
                        pending.admission == *admission
                            && pending.request_log_index == request_log_index
                    })
            },
        )
        .await
    }
}

async fn wait_for_decision<T>(
    mut placement: nervix_primitives::sync::watch::Receiver<u64>,
    mut matching_decision: impl FnMut() -> Option<T>,
    mut still_pending: impl FnMut() -> bool,
) -> Option<T> {
    loop {
        nervix_primitives::task::consume_budget().await;
        drop(placement.borrow_and_update());
        if let Some(decision) = matching_decision() {
            return Some(decision);
        }
        if !still_pending() {
            return matching_decision();
        }
        if placement.changed().await.is_err() {
            return None;
        }
    }
}

impl Proposer {
    /// Submits this node's run-bound admission request through Raft (forwarding to the current
    /// leader when not leading) and returns the committed `request_log_index`.
    pub async fn request_run_admission(
        &self,
        request: ProposeRunAdmissionRequest,
    ) -> error_stack::Result<u64, ConsensusError> {
        let node_id = request.admission.run.node_id().clone();
        if let Some(leader) = self.current_leader().await
            && leader != *self.local_node_id()
        {
            let reply = self
                .inner
                .interconnect
                .request(&leader, RunAdmissionRequestAnnouncement { request })
                .await
                .change_context(ConsensusError::RunAdmissionRequestPending)?;
            return match reply {
                RunAdmissionRequestAnnouncementReply::Committed { request_log_index } => {
                    Ok(request_log_index)
                }
                RunAdmissionRequestAnnouncementReply::Refused(conflict) => {
                    Self::applied_response(ConsensusResponse::Conflict(conflict))?;
                    unreachable!("conflict always returns Err")
                }
                RunAdmissionRequestAnnouncementReply::Retry => {
                    Err(Report::new(ConsensusError::RunAdmissionRequestPending))
                }
                RunAdmissionRequestAnnouncementReply::SenderMismatch => {
                    Err(Report::new(ConsensusError::RunAdmissionSenderMismatch))
                }
            };
        }
        let response = self.write_run_admission_request(request).await?;
        Self::applied_response(response.data)?;
        let request_log_index = match self.run_admission_request(&node_id) {
            Some(committed) => committed.request_log_index,
            None => response.log_id.index,
        };
        Ok(request_log_index)
    }

    async fn write_run_admission_request(
        &self,
        request: ProposeRunAdmissionRequest,
    ) -> error_stack::Result<openraft::raft::ClientWriteResponse<TypeConfig>, ConsensusError> {
        let mut progress = self.subscribe_placement_proposal_progress();
        let tenure = match self.current_leader_tenure() {
            Some(tenure) if tenure.leader_id() == self.local_node_id() => tenure,
            _ => return Err(Report::new(ConsensusError::RunAdmissionRequestPending)),
        };
        let command = ConsensusCommand::RequestRunAdmission {
            request: Box::new(request),
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            progress.before_attempt();
            if self.current_leader_tenure().as_ref() != Some(&tenure) {
                return Err(Report::new(ConsensusError::RunAdmissionRequestPending));
            }
            let result = self.inner.try_placement_write(command.clone()).await;
            let Err(error) = result else {
                return result;
            };
            let Some(block) = PlacementProposalBlock::for_error(error.current_context()) else {
                return Err(error);
            };
            if !progress.changed(block).await {
                return Err(error);
            }
        }
    }

    /// Commits a leader scheduler's [`RunAdmissionDecision`] fenced by `fence`.
    pub async fn commit_run_admission_decision(
        &self,
        fence: RunAdmissionDecisionFence,
        decision: ProposeRunAdmissionDecision,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .try_placement_write(ConsensusCommand::CommitRunAdmissionDecision {
                fence,
                decision: Box::new(decision),
            })
            .await?;
        Self::applied_response(response.data)
    }
}

#[cfg(test)]
mod tests {
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_models::{
        AdmissionGeneration, MoveId, MoveKind, MovePhase, NodeRun, RecordGeneration, RecordedMove,
        ScheduledUnit, Unit, UnitMove, UnitRecord,
    };

    use super::*;

    const TERM: u64 = 3;

    fn run(name: &str, inc: u64) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(
            ClusterNodeName::parse(name).assured("valid node name"),
            ClusterNodeIncarnation::new(inc),
        )
    }

    fn tenure(term: u64) -> LeaderTenure {
        LeaderTenure {
            leader_id: ClusterNodeName::parse("leader").assured("valid leader name"),
            term,
        }
    }

    fn committed_state(identity: &ClusterNodeIdentity) -> StateMachineData {
        let nodes = BTreeMap::from([(
            identity.node_id().clone(),
            BasicNode::new("worker.example:7001"),
        )]);
        let membership = openraft::Membership::new(vec![nodes.keys().cloned().collect()], nodes)
            .assured("one admitted voter");
        let mut state = StateMachineData {
            last_membership: Arc::new(StoredMembership::new(None, membership)),
            ..StateMachineData::default()
        };
        let mut record = Arbitrary::new(&[], Domain::Vocabulary).node_record();
        record.claim.identity = identity.clone();
        state.last_applied_log_id = Some(LogIdOf::new(
            openraft::vote::RaftLeaderId::new(TERM, identity.node_id().clone()),
            10,
        ));
        let applied = apply_consensus_command_at(
            &mut state,
            &ConsensusCommand::AnnounceNodeRecord {
                record: Box::new(record),
            },
            AppliedEntryContext { leader_term: TERM },
        );
        assert_eq!(applied.response, ConsensusResponse::Applied);
        state.placement_generation = 1;
        state
    }

    #[test]
    fn request_and_commit_decision_bind_run_generation_fence_and_loss() {
        let identity = run("worker", 7);
        let mut state = committed_state(&identity);
        let admission = RunAdmissionId::new(identity.clone(), AdmissionGeneration::FIRST);

        state.last_applied_log_id = Some(LogIdOf::new(
            openraft::vote::RaftLeaderId::new(TERM, identity.node_id().clone()),
            15,
        ));
        let req_applied = request(
            &mut state,
            &ProposeRunAdmissionRequest {
                admission: admission.clone(),
                strict_read_log_index: 14,
            },
        );
        assert_eq!(req_applied.response, ConsensusResponse::Applied);
        assert!(req_applied.placement_changed);
        let pending = state
            .run_admission_requests
            .get(identity.node_id())
            .expect("pending request recorded");
        assert_eq!(pending.request_log_index, 15);
        assert_eq!(pending.node_record_revision, 10);

        // Wrong leader term is refused.
        state.last_applied_log_id = Some(LogIdOf::new(
            openraft::vote::RaftLeaderId::new(TERM + 1, identity.node_id().clone()),
            16,
        ));
        let fence = RunAdmissionDecisionFence {
            leader_tenure: tenure(TERM),
            expected_placement_generation: 1,
            expected_runtime_revision: 0,
            expected_node_record_revision: 10,
        };
        let proposed = ProposeRunAdmissionDecision {
            admission: admission.clone(),
            request_log_index: 15,
            scheduler_basis_log_index: 15,
            runtime_revision: 0,
            placement_generation: 1,
            assigned_units: Vec::new(),
            authorized_clock_domains: Vec::new(),
        };
        assert_eq!(
            commit_decision(
                &mut state,
                &fence,
                &proposed,
                AppliedEntryContext {
                    leader_term: TERM + 1,
                },
            )
            .response,
            ConsensusResponse::Conflict(ConsensusConflict::RunAdmission {
                refusal: RunAdmissionRefusal::AnotherLeader,
            })
        );

        // Stale placement generation is refused.
        let mut stale_fence = fence.clone();
        stale_fence.expected_placement_generation = 0;
        assert_eq!(
            commit_decision(
                &mut state,
                &stale_fence,
                &proposed,
                AppliedEntryContext { leader_term: TERM },
            )
            .response,
            ConsensusResponse::Conflict(ConsensusConflict::RunAdmission {
                refusal: RunAdmissionRefusal::InputsChanged,
            })
        );

        // Valid decision commits cleanly and clears pending request.
        assert_eq!(
            commit_decision(
                &mut state,
                &fence,
                &proposed,
                AppliedEntryContext { leader_term: TERM },
            )
            .response,
            ConsensusResponse::Applied
        );
        assert!(
            state
                .run_admission_requests
                .get(identity.node_id())
                .is_none()
        );
        let decision = state
            .run_admission_decisions
            .get(identity.node_id())
            .expect("decision committed");
        assert_eq!(decision.basis.request_log_index, 15);
        assert_eq!(decision.basis.decision_log_index, 16);
        assert!(decision.authorizes_request(&admission, 15).is_ok());

        // Recording the run lost clears the active admission decision so returning requires a
        // fresh admission generation.
        end(&mut state, identity.node_id());
        assert!(
            state
                .run_admission_decisions
                .get(identity.node_id())
                .is_none()
        );
    }

    #[test]
    fn commit_decision_refuses_switched_move_former_source() {
        let identity = run("worker", 7);
        let mut state = committed_state(&identity);
        let domain = DomainName::parse("orders").assured("valid domain");
        let unit = nervix_models::NodeUnitRef::new(
            nervix_models::NodeRef::new(
                nervix_models::ModelKind::Relay,
                nervix_models::ModelName::parse("events").assured("valid relay"),
            ),
            Unit::SINGLE,
        );
        let scheduled = ScheduledUnit {
            primary_node: Some(identity.node_id().clone()),
            assigned_nodes: vec![identity.node_id().clone()],
            ownership_transition: None,
            wasm_state_generations: None,
            wasm_state_reset: None,
            wasm_state_recovery: None,
        };
        let move_id = MoveId::from_u128(9);
        let record = UnitRecord {
            generation: RecordGeneration::FIRST,
            owner_revision: 5,
            actual: scheduled,
            moving: Some(RecordedMove {
                unit_move: UnitMove {
                    id: move_id,
                    kind: MoveKind::Planned,
                    source: NodeRun {
                        node: identity.node_id().clone(),
                        incarnation: identity.incarnation(),
                    },
                    destination: Some(NodeRun {
                        node: ClusterNodeName::parse("other").assured("valid node"),
                        incarnation: ClusterNodeIncarnation::new(1),
                    }),
                    planned_against: Some(RecordGeneration::FIRST),
                    origin: None,
                },
                phase: MovePhase::Switched,
                begun_at: 8,
            }),
        };
        state
            .schedule
            .put_unit_for_test(&domain, unit.clone(), record);

        let admission = RunAdmissionId::new(identity.clone(), AdmissionGeneration::FIRST);
        state.last_applied_log_id = Some(LogIdOf::new(
            openraft::vote::RaftLeaderId::new(TERM, identity.node_id().clone()),
            15,
        ));
        assert_eq!(
            request(
                &mut state,
                &ProposeRunAdmissionRequest {
                    admission: admission.clone(),
                    strict_read_log_index: 14,
                },
            )
            .response,
            ConsensusResponse::Applied
        );

        state.last_applied_log_id = Some(LogIdOf::new(
            openraft::vote::RaftLeaderId::new(TERM, identity.node_id().clone()),
            16,
        ));
        let fence = RunAdmissionDecisionFence {
            leader_tenure: tenure(TERM),
            expected_placement_generation: 1,
            expected_runtime_revision: 0,
            expected_node_record_revision: 10,
        };
        let bad_proposed = ProposeRunAdmissionDecision {
            admission,
            request_log_index: 15,
            scheduler_basis_log_index: 15,
            runtime_revision: 0,
            placement_generation: 1,
            assigned_units: vec![AuthorizedUnitAssignment {
                domain,
                unit,
                role: AuthorizedUnitRole::Primary {
                    owner_revision: 5,
                    unit_generation: RecordGeneration::FIRST,
                    move_id: Some(move_id),
                    move_phase: Some(MovePhase::Switched),
                },
            }],
            authorized_clock_domains: Vec::new(),
        };
        assert_eq!(
            commit_decision(
                &mut state,
                &fence,
                &bad_proposed,
                AppliedEntryContext { leader_term: TERM },
            )
            .response,
            ConsensusResponse::Conflict(ConsensusConflict::RunAdmission {
                refusal: RunAdmissionRefusal::InvalidUnitAssignment,
            })
        );
    }

    #[test]
    fn bolero_run_admissions_preserve_every_request_decision_and_refusal() {
        use crate::{durable_batch::DurableBatch, storage_decode};

        bolero::check!()
            .with_iterations(128)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                if bytes.len() < 48 {
                    return;
                }
                let read_u64 = |offset: usize| -> u64 {
                    let mut buf = [0_u8; 8];
                    buf.copy_from_slice(&bytes[offset..offset + 8]);
                    u64::from_le_bytes(buf)
                };
                let inc = read_u64(0).max(1);
                let gen_raw = read_u64(8).max(1);
                let strict_read_idx = read_u64(16) % 10_000;
                let request_idx = strict_read_idx.saturating_add((read_u64(24) % 100).max(1));
                let basis_offset = read_u64(32) % 100;
                let decision_offset = (read_u64(40) % 100).max(1);
                let basis_idx = request_idx.saturating_add(basis_offset);
                let decision_idx = basis_idx.saturating_add(decision_offset);

                let identity = run("worker", inc);
                let mut state = committed_state(&identity);
                let generation = AdmissionGeneration::new(
                    std::num::NonZeroU64::new(gen_raw).unwrap_or(std::num::NonZeroU64::MIN),
                );
                let admission = RunAdmissionId::new(identity.clone(), generation);
                let proposed_req = ProposeRunAdmissionRequest {
                    admission: admission.clone(),
                    strict_read_log_index: strict_read_idx,
                };
                state.last_applied_log_id = Some(LogIdOf::new(
                    openraft::vote::RaftLeaderId::new(TERM, identity.node_id().clone()),
                    request_idx,
                ));
                assert_eq!(
                    request(&mut state, &proposed_req).response,
                    ConsensusResponse::Applied
                );
                let committed_req = state
                    .run_admission_requests
                    .get(identity.node_id())
                    .cloned()
                    .assured("accepted request is stored");
                let encoded_req = DurableBatch::encode(&committed_req, 1 << 20)
                    .assured("request encodes canonically");
                assert_eq!(
                    storage_decode::<CommittedRunAdmissionRequest>(&encoded_req)
                        .assured("request decodes"),
                    committed_req
                );

                // Wrong placement generation is always fenced without consuming the request.
                state.last_applied_log_id = Some(LogIdOf::new(
                    openraft::vote::RaftLeaderId::new(TERM, identity.node_id().clone()),
                    decision_idx,
                ));
                let stale_fence = RunAdmissionDecisionFence {
                    leader_tenure: tenure(TERM),
                    expected_placement_generation: state.placement_generation.wrapping_add(1),
                    expected_runtime_revision: state.runtime_revision,
                    expected_node_record_revision: committed_req.node_record_revision,
                };
                let proposed_decision = ProposeRunAdmissionDecision {
                    admission: admission.clone(),
                    request_log_index: request_idx,
                    scheduler_basis_log_index: basis_idx,
                    runtime_revision: state.runtime_revision,
                    placement_generation: state.placement_generation,
                    assigned_units: Vec::new(),
                    authorized_clock_domains: Vec::new(),
                };
                assert_eq!(
                    commit_decision(
                        &mut state,
                        &stale_fence,
                        &proposed_decision,
                        AppliedEntryContext { leader_term: TERM },
                    )
                    .response,
                    ConsensusResponse::Conflict(ConsensusConflict::RunAdmission {
                        refusal: RunAdmissionRefusal::InputsChanged,
                    })
                );

                // Exact fence commits the decision and round-trips through storage encoding.
                let valid_fence = RunAdmissionDecisionFence {
                    leader_tenure: tenure(TERM),
                    expected_placement_generation: state.placement_generation,
                    expected_runtime_revision: state.runtime_revision,
                    expected_node_record_revision: committed_req.node_record_revision,
                };
                assert_eq!(
                    commit_decision(
                        &mut state,
                        &valid_fence,
                        &proposed_decision,
                        AppliedEntryContext { leader_term: TERM },
                    )
                    .response,
                    ConsensusResponse::Applied
                );
                let committed_decision = state
                    .run_admission_decisions
                    .get(identity.node_id())
                    .cloned()
                    .assured("committed decision is stored");
                assert!(
                    committed_decision
                        .authorizes_request(&admission, request_idx)
                        .is_ok()
                );
                let encoded_dec = DurableBatch::encode(&committed_decision, 1 << 20)
                    .assured("decision encodes canonically");
                assert_eq!(
                    storage_decode::<RunAdmissionDecision>(&encoded_dec)
                        .assured("decision decodes"),
                    committed_decision
                );
            });
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use std::future::Future;

    use nervix_model_harness::shuttle::check_dfs;
    use nervix_primitives::{
        sync::{Arc, blocking::Mutex, watch},
        task,
    };

    use super::*;

    fn run(model: impl Future<Output = ()>) {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the modeled runtime needs no external resources")
            .block_on(model);
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct ModeledState {
        pending_generation: Option<u64>,
        decision_generation: Option<u64>,
        switched_away: bool,
    }

    #[test]
    fn shuttle_a_committed_decision_racing_its_read_wakes_admission() {
        check_dfs(
            || {
                run(async {
                    let (changed, subscribed) = watch::channel(0_u64);
                    let state = Arc::new(Mutex::new(ModeledState {
                        pending_generation: Some(1),
                        decision_generation: None,
                        switched_away: false,
                    }));
                    let reader = state.clone();
                    let waiter = task::spawn(async move {
                        wait_for_decision(
                            subscribed,
                            || {
                                let guard = reader.lock();
                                (guard.decision_generation == Some(1)).then_some(1_u64)
                            },
                            || {
                                let guard = reader.lock();
                                guard.pending_generation == Some(1)
                            },
                        )
                        .await
                    });
                    {
                        let mut guard = state.lock();
                        guard.pending_generation = None;
                        guard.decision_generation = Some(1);
                    }
                    changed.send_replace(1);
                    assert_eq!(waiter.await.expect("waiter completes"), Some(1));
                })
            },
            Some(1_000),
        );
    }

    #[test]
    fn shuttle_superseding_a_pending_request_ends_the_earlier_admission_wait() {
        check_dfs(
            || {
                run(async {
                    let (changed, subscribed) = watch::channel(0_u64);
                    let state = Arc::new(Mutex::new(ModeledState {
                        pending_generation: Some(1),
                        decision_generation: None,
                        switched_away: false,
                    }));
                    let reader = state.clone();
                    let waiter = task::spawn(async move {
                        wait_for_decision(
                            subscribed,
                            || {
                                let guard = reader.lock();
                                (guard.decision_generation == Some(1)).then_some(1_u64)
                            },
                            || {
                                let guard = reader.lock();
                                guard.pending_generation == Some(1)
                            },
                        )
                        .await
                    });
                    // A newer incarnation or admission generation supersedes generation 1.
                    {
                        let mut guard = state.lock();
                        guard.pending_generation = Some(2);
                    }
                    changed.send_replace(1);
                    assert_eq!(waiter.await.expect("waiter ends"), None);
                })
            },
            Some(1_000),
        );
    }

    #[test]
    fn shuttle_a_switch_revoking_a_former_sources_decision_wakes_and_fences_activation() {
        check_dfs(
            || {
                run(async {
                    let (changed, subscribed) = watch::channel(0_u64);
                    let state = Arc::new(Mutex::new(ModeledState {
                        pending_generation: Some(1),
                        decision_generation: None,
                        switched_away: false,
                    }));
                    let reader = state.clone();
                    let activator = task::spawn(async move {
                        let admitted = wait_for_decision(
                            subscribed,
                            || {
                                let guard = reader.lock();
                                (guard.decision_generation == Some(1)).then_some(1_u64)
                            },
                            || {
                                let guard = reader.lock();
                                guard.pending_generation == Some(1)
                            },
                        )
                        .await;
                        // Recheck committed grant immediately before activation, matching
                        // `verify_still_admitted` in `activate_prepared_state`.
                        if admitted.is_some() {
                            let guard = reader.lock();
                            let can_activate =
                                guard.decision_generation == Some(1) && !guard.switched_away;
                            assert!(
                                !can_activate || !guard.switched_away,
                                "switched-away former source must never activate"
                            );
                            can_activate
                        } else {
                            false
                        }
                    });
                    let switcher = task::spawn(async move {
                        {
                            let mut guard = state.lock();
                            guard.switched_away = true;
                            guard.pending_generation = None;
                            guard.decision_generation = None;
                        }
                        changed.send_replace(1);
                    });
                    switcher.await.expect("switcher finishes");
                    let activated = activator.await.expect("activator finishes");
                    assert!(
                        !activated,
                        "a revoked or switched-away former source must never activate"
                    );
                })
            },
            Some(1_000),
        );
    }
}
