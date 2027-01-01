//! The committed verdicts that a member's recorded run is lost.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Recording and withdrawing the verdict about the run a member's record names, under
//!   the leader tenure that judged it, ending a verdict with its run's record, and reading the
//!   verdicts.
//! - **Depends on.** Membership, committed node records, replicated records and a leader's
//!   catch-up with its log.
//! - **Must not know.** Probes, the node-unavailability interval, gossip or placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns replicated node loss verdicts")
)]

use nervix_models::{NodeLoss, Timestamp};

use super::*;

/// Why a verdict about one run of a node was neither recorded nor withdrawn.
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
pub enum NodeLossRefusal {
    #[error("the leader that judged the run no longer leads")]
    AnotherLeader,
    #[error("the run's node is not a member")]
    NotMember,
    #[error("the node's committed record names another run")]
    AnotherRun,
}

/// One member as its recorded run stands: the address its membership records, the run its record
/// names, absent before it commits one, and the verdict recorded about that run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedMember {
    pub address: String,
    pub run: Option<ClusterNodeIncarnation>,
    pub loss: Option<NodeLoss>,
}

/// The members a leader judges, and the tenure it leads under.
#[derive(Debug, Clone)]
pub struct LedMembers {
    tenure: LeaderTenure,
    members: BTreeMap<ClusterNodeName, RecordedMember>,
}

impl LedMembers {
    pub fn tenure(&self) -> &LeaderTenure {
        &self.tenure
    }

    pub fn members(&self) -> &BTreeMap<ClusterNodeName, RecordedMember> {
        &self.members
    }
}

/// Records that `run` is lost. The first verdict about a run stands: recording it again changes
/// neither its time nor its term.
pub(super) fn record(
    state: &mut StateMachineData,
    run: &ClusterNodeIdentity,
    since: Timestamp,
    tenure: &LeaderTenure,
    context: AppliedEntryContext,
) -> AppliedConsensusCommand {
    if let Some(refusal) = refusal(state, run, tenure, context) {
        return AppliedConsensusCommand::conflict(ConsensusConflict::NodeLoss { refusal });
    }
    let changed = !state.node_losses.contains_key(run.node_id());
    if changed {
        state.node_losses.insert(
            run.node_id().clone(),
            NodeLoss {
                incarnation: run.incarnation(),
                since,
                term: tenure.term,
            },
        );
        // Recording a run lost revokes any active admission grant or pending request for that
        // node so returning after loss requires a fresh scheduler admission decision.
        run_admissions::end(state, run.node_id());
    }
    AppliedConsensusCommand::applied(StateMachineChanges {
        placement_changed: changed,
        ..StateMachineChanges::default()
    })
}

/// Withdraws the verdict about `run`, if one is recorded.
pub(super) fn withdraw(
    state: &mut StateMachineData,
    run: &ClusterNodeIdentity,
    tenure: &LeaderTenure,
    context: AppliedEntryContext,
) -> AppliedConsensusCommand {
    if let Some(refusal) = refusal(state, run, tenure, context) {
        return AppliedConsensusCommand::conflict(ConsensusConflict::NodeLoss { refusal });
    }
    let changed = state.node_losses.contains_key(run.node_id());
    if changed {
        end(state, run.node_id());
    }
    AppliedConsensusCommand::applied(StateMachineChanges {
        placement_changed: changed,
        ..StateMachineChanges::default()
    })
}

/// Ends the verdict about `node` with the record of the run it judged.
pub(super) fn end(state: &mut StateMachineData, node: &ClusterNodeName) {
    state.node_losses.remove(node);
}

/// Why a verdict about `run` judged under `tenure` does not apply, or `None` when it does: the
/// tenure still leads, and `run` is the run the record of a member names. A verdict ends with its
/// run's record, so the one a node has is about that run.
fn refusal(
    state: &StateMachineData,
    run: &ClusterNodeIdentity,
    tenure: &LeaderTenure,
    context: AppliedEntryContext,
) -> Option<NodeLossRefusal> {
    if context.leader_term != tenure.term {
        return Some(NodeLossRefusal::AnotherLeader);
    }
    let member = state
        .last_membership
        .membership()
        .nodes()
        .any(|(node, _)| node == run.node_id());
    if !member {
        return Some(NodeLossRefusal::NotMember);
    }
    match state.node_records.get(run.node_id()) {
        Some(committed) if committed.record.identity() == run => None,
        Some(_) | None => Some(NodeLossRefusal::AnotherRun),
    }
}

impl StateMachineData {
    /// Every member with the address its membership records, its recorded run and the verdict about
    /// it.
    fn recorded_members(&self) -> BTreeMap<ClusterNodeName, RecordedMember> {
        self.last_membership
            .membership()
            .nodes()
            .map(|(node, member)| {
                let run = self
                    .node_records
                    .get(node)
                    .map(|committed| committed.record.identity().incarnation());
                let recorded = RecordedMember {
                    address: member.addr.clone(),
                    run,
                    loss: self.node_losses.get(node).copied(),
                };
                (node.clone(), recorded)
            })
            .collect()
    }
}

impl Observer {
    /// Every member with the address its membership records, its recorded run and the verdict about
    /// it, as this node's applied state has them.
    pub fn recorded_members(&self) -> BTreeMap<ClusterNodeName, RecordedMember> {
        self.inner.store.inner.state().recorded_members()
    }

    /// Every verdict that a run is lost, by node.
    pub fn node_losses(&self) -> BTreeMap<ClusterNodeName, NodeLoss> {
        (&self.inner.store.inner.state().node_losses).into()
    }
}

impl Proposer {
    /// The members this node judges while it leads, read once its state holds everything its
    /// predecessors wrote, so it judges the runs and by the verdicts the cluster recorded. The wait
    /// for that ends with the tenure, and `None` says that this node does not lead, or stopped
    /// leading meanwhile.
    pub async fn led_members(&self) -> Option<LedMembers> {
        // A node that does not lead is the only one whose wait for a tenure fails.
        let Ok(tenure) = self.caught_up_tenure().await else {
            return None;
        };
        let members = self.inner.store.inner.state().recorded_members();
        Some(LedMembers { tenure, members })
    }

    /// Records through Raft that `run` is lost, as the leader of `tenure` judged it at `since`.
    pub async fn record_node_loss(
        &self,
        run: ClusterNodeIdentity,
        since: Timestamp,
        tenure: LeaderTenure,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .try_placement_write(ConsensusCommand::RecordNodeLoss { run, since, tenure })
            .await?;
        Self::applied_response(response.data)
    }

    /// Withdraws through Raft the verdict about `run`, which answers the leader of `tenure` again.
    pub async fn withdraw_node_loss(
        &self,
        run: ClusterNodeIdentity,
        tenure: LeaderTenure,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .try_placement_write(ConsensusCommand::WithdrawNodeLoss { run, tenure })
            .await?;
        Self::applied_response(response.data)
    }
}

#[cfg(test)]
mod tests {
    use nervix_arbitrary::{Arbitrary, Domain};

    use super::*;
    use crate::durable_batch::DurableBatch;

    const TERM: u64 = 5;

    fn run(incarnation: u64) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(
            ClusterNodeName::parse("worker").expect("node name"),
            ClusterNodeIncarnation::new(incarnation),
        )
    }

    fn tenure(term: u64) -> LeaderTenure {
        LeaderTenure {
            leader_id: ClusterNodeName::parse("leader").expect("node name"),
            term,
        }
    }

    fn at(seconds: i64) -> Timestamp {
        Timestamp::from_unix_nanos(seconds * 1_000_000_000)
    }

    fn node_record(identity: ClusterNodeIdentity) -> NodeRecord {
        let mut record = Arbitrary::new(&[], Domain::Vocabulary).node_record();
        record.claim.identity = identity;
        record
    }

    /// A state whose member `worker` committed the record of its run 7.
    fn state() -> StateMachineData {
        let identity = run(7);
        let nodes = BTreeMap::from([(
            identity.node_id().clone(),
            BasicNode::new("worker.example:7001"),
        )]);
        let membership = openraft::Membership::new(vec![nodes.keys().cloned().collect()], nodes)
            .expect("one admitted voter");
        let mut state = StateMachineData {
            last_membership: Arc::new(StoredMembership::new(None, membership)),
            ..StateMachineData::default()
        };
        assert_eq!(
            apply(
                &mut state,
                ConsensusCommand::AnnounceNodeRecord {
                    record: Box::new(node_record(identity)),
                },
                TERM,
            ),
            ConsensusResponse::Applied
        );
        state
    }

    fn apply(
        state: &mut StateMachineData,
        command: ConsensusCommand,
        leader_term: u64,
    ) -> ConsensusResponse {
        apply_consensus_command_at(state, &command, AppliedEntryContext { leader_term }).response
    }

    fn record_loss(
        state: &mut StateMachineData,
        run: ClusterNodeIdentity,
        since: Timestamp,
        term: u64,
    ) -> ConsensusResponse {
        let command = ConsensusCommand::RecordNodeLoss {
            run,
            since,
            tenure: tenure(term),
        };
        apply(state, command, term)
    }

    fn refused(refusal: NodeLossRefusal) -> ConsensusResponse {
        ConsensusResponse::Conflict(ConsensusConflict::NodeLoss { refusal })
    }

    fn loss(state: &StateMachineData) -> Option<NodeLoss> {
        state.node_losses.get(run(7).node_id()).copied()
    }

    #[test]
    fn the_first_verdict_about_a_run_stands_until_it_is_withdrawn() {
        let mut state = state();
        assert_eq!(loss(&state), None);
        assert_eq!(
            record_loss(&mut state, run(7), at(100), TERM),
            ConsensusResponse::Applied
        );
        let recorded = NodeLoss {
            incarnation: ClusterNodeIncarnation::new(7),
            since: at(100),
            term: TERM,
        };
        assert_eq!(loss(&state), Some(recorded));
        assert_eq!(state.schedule_topology_inputs().lost_runs(), &[run(7)]);

        // A later leader that judges the same run the same way keeps the verdict it found.
        assert_eq!(
            record_loss(&mut state, run(7), at(200), TERM + 1),
            ConsensusResponse::Applied
        );
        assert_eq!(loss(&state), Some(recorded));

        let withdrawal = ConsensusCommand::WithdrawNodeLoss {
            run: run(7),
            tenure: tenure(TERM + 1),
        };
        assert_eq!(
            apply(&mut state, withdrawal.clone(), TERM + 1),
            ConsensusResponse::Applied
        );
        assert_eq!(loss(&state), None);
        assert_eq!(state.schedule_topology_inputs().lost_runs(), &[]);
        assert_eq!(
            apply(&mut state, withdrawal, TERM + 1),
            ConsensusResponse::Applied,
            "withdrawing a verdict that is gone changes nothing"
        );
    }

    #[test]
    fn judging_the_committed_verdict_again_does_not_publish_a_placement_change() {
        let mut state = state();
        let context = AppliedEntryContext { leader_term: TERM };
        let run = run(7);
        let tenure = tenure(TERM);
        let recorded = record(&mut state, &run, at(100), &tenure, context);
        assert!(recorded.placement_changed);
        let judged_again = record(&mut state, &run, at(101), &tenure, context);
        assert!(!judged_again.placement_changed);
        let withdrawn = withdraw(&mut state, &run, &tenure, context);
        assert!(withdrawn.placement_changed);
        let already_withdrawn = withdraw(&mut state, &run, &tenure, context);
        assert!(!already_withdrawn.placement_changed);
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn shuttle_a_committed_loss_verdict_wakes_one_pass_without_a_second_proposal() {
        use nervix_interconnect::{HealthProbeAnswer, LossRuling, RunProbes};
        use nervix_model_harness::shuttle::check_dfs;
        use nervix_primitives::{runtime::Builder, sync::watch, time::Instant};

        check_dfs(
            || {
                Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("the modeled runtime needs no external resources")
                    .block_on(async {
                        let mut state = state();
                        let run = run(7);
                        let started = Instant::now();
                        let interval = Duration::from_secs(2);
                        let mut probes = RunProbes::default();
                        probes.follow(&BTreeMap::from([(
                            run.node_id().clone(),
                            Some(run.incarnation()),
                        )]));
                        for observed_at in [started, started + Duration::from_secs(1)] {
                            assert!(probes.record(
                                run.node_id(),
                                Some(run.incarnation()),
                                &HealthProbeAnswer::Failed,
                                observed_at,
                                interval,
                            ));
                        }
                        let due = started + interval;
                        let (committed, mut placement) = watch::channel(0);
                        drop(placement.borrow_and_update());
                        let lost = state.recorded_members()[run.node_id()].loss.is_some();
                        assert_eq!(
                            probes.ruling(&run, lost, due, interval),
                            Some(LossRuling::Record)
                        );

                        let applied = record(
                            &mut state,
                            &run,
                            at(100),
                            &tenure(TERM),
                            AppliedEntryContext { leader_term: TERM },
                        );
                        assert!(applied.placement_changed);
                        committed.send_replace(1);
                        placement
                            .changed()
                            .await
                            .expect("the verdict was committed");
                        let lost = state.recorded_members()[run.node_id()].loss.is_some();
                        assert_eq!(probes.ruling(&run, lost, due, interval), None);
                        assert!(!placement.has_changed().expect("the publisher is live"));
                    });
            },
            Some(100),
        );
    }

    #[test]
    fn a_verdict_is_refused_unless_its_leader_leads_and_its_run_is_a_members_recorded_run() {
        let mut state = state();
        let unchanged = state.clone();
        assert_eq!(
            apply(
                &mut state,
                ConsensusCommand::RecordNodeLoss {
                    run: run(7),
                    since: at(100),
                    tenure: tenure(TERM),
                },
                TERM + 1,
            ),
            refused(NodeLossRefusal::AnotherLeader)
        );
        for other in [run(6), run(8)] {
            assert_eq!(
                record_loss(&mut state, other, at(100), TERM),
                refused(NodeLossRefusal::AnotherRun)
            );
        }
        let stranger = ClusterNodeIdentity::new(
            ClusterNodeName::parse("stranger").expect("node name"),
            ClusterNodeIncarnation::new(7),
        );
        assert_eq!(
            record_loss(&mut state, stranger, at(100), TERM),
            refused(NodeLossRefusal::NotMember)
        );
        assert_eq!(state, unchanged, "a refused verdict records nothing");

        assert_eq!(
            record_loss(&mut state, run(7), at(100), TERM),
            ConsensusResponse::Applied
        );
        let recorded = state.clone();
        for (withdrawn, term, refusal) in [
            (run(7), TERM + 1, NodeLossRefusal::AnotherLeader),
            (run(8), TERM, NodeLossRefusal::AnotherRun),
        ] {
            let withdrawal = ConsensusCommand::WithdrawNodeLoss {
                run: withdrawn,
                tenure: tenure(TERM),
            };
            assert_eq!(apply(&mut state, withdrawal, term), refused(refusal));
        }
        assert_eq!(state, recorded, "a refused withdrawal keeps the verdict");
    }

    #[test]
    fn a_verdict_ends_with_the_record_of_its_run() {
        let mut replaced = state();
        record_loss(&mut replaced, run(7), at(100), TERM);
        let repeated = ConsensusCommand::AnnounceNodeRecord {
            record: Box::new(node_record(run(7))),
        };
        assert_eq!(
            apply(&mut replaced, repeated, TERM),
            ConsensusResponse::Applied
        );
        assert!(
            loss(&replaced).is_some(),
            "a run that only repeats its record is still the run the verdict judged"
        );
        let successor = ConsensusCommand::AnnounceNodeRecord {
            record: Box::new(node_record(run(8))),
        };
        assert_eq!(
            apply(&mut replaced, successor, TERM),
            ConsensusResponse::Applied
        );
        assert_eq!(loss(&replaced), None);

        let mut fenced = state();
        record_loss(&mut fenced, run(7), at(100), TERM);
        let fence = ConsensusCommand::FenceNodeAdmission { identity: run(7) };
        assert_eq!(apply(&mut fenced, fence, TERM), ConsensusResponse::Applied);
        assert_eq!(loss(&fenced), None);
    }

    #[test]
    fn a_verdict_recorded_or_withdrawn_after_a_plan_read_its_node_refuses_the_plan() {
        let domain = DomainName::parse("orders").expect("domain name");
        let worker = run(7).node_id().clone();
        let used = |state: &StateMachineData| {
            state
                .domain_planning_inputs(&domain)
                .start_reads(Some(&worker))
        };
        let ineligible = DomainReadConflict::Eligibility {
            domain: domain.clone(),
            node: worker.clone(),
        };
        let mut state = state();
        let before = used(&state);
        assert!(state.validate_domain_reads(&before).is_ok());
        record_loss(&mut state, run(7), at(100), TERM);
        let refusal = state
            .validate_domain_reads(&before)
            .expect_err("the plan counted on the run");
        assert_eq!(refusal.current_context(), &ineligible);

        let while_lost = used(&state);
        assert!(state.validate_domain_reads(&while_lost).is_ok());
        let withdrawal = ConsensusCommand::WithdrawNodeLoss {
            run: run(7),
            tenure: tenure(TERM),
        };
        apply(&mut state, withdrawal, TERM);
        let refusal = state
            .validate_domain_reads(&while_lost)
            .expect_err("the plan moved work off a run that answers again");
        assert_eq!(refusal.current_context(), &ineligible);
    }

    #[test]
    fn recorded_members_name_each_members_address_run_and_verdict() {
        let mut state = state();
        record_loss(&mut state, run(7), at(100), TERM);
        let members = state.recorded_members();
        assert_eq!(
            members,
            BTreeMap::from([(
                run(7).node_id().clone(),
                RecordedMember {
                    address: "worker.example:7001".to_string(),
                    run: Some(ClusterNodeIncarnation::new(7)),
                    loss: loss(&state),
                },
            )])
        );
    }

    #[test]
    fn bolero_node_losses_preserve_every_verdict_command_and_refusal() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let verdict = arbitrary.node_loss();
                let encoded =
                    DurableBatch::encode(&verdict, 4096).expect("a bounded verdict fits a record");
                let decoded =
                    storage_decode::<NodeLoss>(&encoded).expect("a current verdict decodes");
                assert_eq!(decoded, verdict);

                let tenure = LeaderTenure {
                    leader_id: arbitrary.rule_name(),
                    term: arbitrary.entropy().any_u64(),
                };
                for command in [
                    ConsensusCommand::RecordNodeLoss {
                        run: arbitrary.node_identity(),
                        since: arbitrary.timestamp(),
                        tenure: tenure.clone(),
                    },
                    ConsensusCommand::WithdrawNodeLoss {
                        run: arbitrary.node_identity(),
                        tenure: tenure.clone(),
                    },
                ] {
                    let encoded =
                        DurableBatch::encode(&command, 4096).expect("a verdict command fits");
                    assert_eq!(
                        storage_decode::<ConsensusCommand>(&encoded)
                            .expect("a current verdict command decodes"),
                        command
                    );
                }
                for refusal in [
                    NodeLossRefusal::AnotherLeader,
                    NodeLossRefusal::NotMember,
                    NodeLossRefusal::AnotherRun,
                ] {
                    let conflict = ConsensusConflict::NodeLoss { refusal };
                    let encoded =
                        DurableBatch::encode(&conflict, 4096).expect("a typed refusal fits");
                    assert_eq!(
                        storage_decode::<ConsensusConflict>(&encoded)
                            .expect("a current refusal decodes"),
                        conflict
                    );
                }
            });
    }
}
