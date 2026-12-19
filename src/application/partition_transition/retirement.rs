//! The leader's retirement of a parametrizer's partition transitions: one held question to each
//! node that runs the transition's keyed units, and the commit once every node answered.
//!
//! Layer: control plane.
//!
//! - **Owns.** The questions the leader holds about each transition its committed schedule holds,
//!   the inputs each retirement is planned from, the retirement commit, and the input a waiting or
//!   refused retirement waits for.
//! - **Depends on.** The committed schedule, transactions and leadership, a domain's alteration
//!   guard, consensus proposal progress, and the drain exchange that carries each question.
//! - **Must not know.** How a unit moves its keys, or the keys themselves: a question names units
//!   and an answer counts keys.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    future::{Future, pending},
};

use futures_util::{FutureExt as _, StreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use meticulous::OptionExt as _;
use nervix_consensus::{
    AutomaticScheduleFence, AutomaticScheduleInput, ConsensusConflict, ConsensusError,
    DomainPlanningInputs, PlacementProposalBlock, TransactionState,
};
use nervix_interconnect::{PartitionTransitionDrainRequest, PartitionTransitionDrainStatus};
use nervix_models::{
    ClusterNodeName, DomainName, NodeUnitRef, ParametrizerName, PartitionEpochNumber,
    ScheduledDomain,
};
use nervix_primitives::sync::{CancellationToken, watch};
use tracing::{debug, info, warn};

use crate::application::{
    entity_gate::{AskAgain, UnansweredDrain},
    session_service::SessionServiceImpl,
};

#[cfg(all(test, feature = "shuttle"))]
#[path = "retirement_shuttle_tests.rs"]
mod shuttle_tests;

/// One transition the committed schedule holds: a parametrizer of a domain.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TransitionKey {
    domain: DomainName,
    parametrizer: ParametrizerName,
}

/// What one node answered about its units of a transition.
#[derive(Debug, Clone, Copy)]
struct SettledNode {
    /// The run that answered over the interconnect. Absent for this node's own units.
    run: Option<u64>,
    /// The keys the node's units claimed in the epoch.
    claimed: u64,
}

/// One node's answer to a round's question, or its withdrawal.
#[derive(Debug)]
struct NodeAnswer {
    key: TransitionKey,
    round: u64,
    node: ClusterNodeName,
    settled: Option<SettledNode>,
}

/// Why a retirement commit was refused, by what clears it.
#[derive(Clone, Copy)]
enum Refusal {
    /// Raft progress clears it while this node leads: a quorum acknowledgement or log room.
    Blocked(PlacementProposalBlock),
    /// Something the commit read changed before it applied: a commit planned again from the current
    /// inputs may commit, with the round's answers while they still stand.
    Stale,
    /// A transaction, an alteration or the holder of the domain's mutation lease, such as a command
    /// that stops or starts it, was changing the domain.
    DomainChanging,
    /// Anything else, such as another leader or a refusal that is a defect: only a newer schedule
    /// or another leadership plans the round again.
    Other,
}

impl Refusal {
    fn of(error: &ConsensusError) -> Self {
        if let Some(block) = PlacementProposalBlock::for_error(error) {
            return Self::Blocked(block);
        }
        match error {
            ConsensusError::Conflict(ConsensusConflict::DomainReads { .. }) => Self::Stale,
            ConsensusError::Conflict(ConsensusConflict::DomainMutation { .. }) => {
                Self::DomainChanging
            }
            _ => Self::Other,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Blocked(PlacementProposalBlock::Quorum) => "unconfirmed lease",
            Self::Blocked(PlacementProposalBlock::LogRoom) => "full log",
            Self::Stale => "changed reads",
            Self::DomainChanging => "domain being changed",
            Self::Other => "other",
        }
    }
}

/// What the leader asks about one transition, and what its answers stand on: the planning inputs
/// it read before it asked. The round lasts while newer inputs read its keyed units and the runs
/// that own them as those did, so a unit that moved or a run that ended asks again. The commit is
/// planned from the inputs of the pass that makes it and depends on those units and runs as they
/// read there, so a commit whose reads change before it applies is refused rather than retiring on
/// an answer that no longer holds.
struct RetirementRound {
    /// Tags the answers of this round's questions, so an answer to a round that was replaced never
    /// counts for its successor.
    number: u64,
    epoch: PartitionEpochNumber,
    planning: DomainPlanningInputs,
    fence: AutomaticScheduleFence,
    /// The transition's keyed units, which its questions are about.
    units: BTreeSet<NodeUnitRef>,
    /// Every keyed unit, by the node the committed schedule runs it on.
    owners: BTreeMap<ClusterNodeName, Vec<NodeUnitRef>>,
    /// Some keyed unit has no node running it, so nothing can answer for it: the round waits for a
    /// schedule that places it.
    unowned: bool,
    settled: BTreeMap<ClusterNodeName, SettledNode>,
    /// The committed schedule a commit was refused under, for a reason only a newer schedule or
    /// another leadership clears.
    refused: Option<ScheduledDomain>,
    /// Withdraws every question of the round.
    questions: CancellationToken,
}

impl RetirementRound {
    /// Whether every node that runs a keyed unit answered.
    fn answered(&self) -> bool {
        !self.unowned
            && self
                .owners
                .keys()
                .all(|owner| self.settled.contains_key(owner))
    }

    /// Whether this round's questions and answers still stand for the transition a committed
    /// schedule holds in `epoch` with the keyed units `units`, under the leadership `fence` names,
    /// as `planning` reads them: the epoch, the leader's tenure and the units are the ones it asked
    /// about, every unit keeps its node and its record, and every node that runs one keeps its run.
    /// Any other change to the domain's schedule, such as another parametrizer's transition
    /// beginning or retiring, leaves them standing.
    fn stands(
        &self,
        epoch: PartitionEpochNumber,
        units: &BTreeSet<NodeUnitRef>,
        fence: &AutomaticScheduleFence,
        planning: &DomainPlanningInputs,
    ) -> bool {
        if self.epoch != epoch || &self.fence != fence || &self.units != units {
            return false;
        }
        let answered = self.planning.answered_by(self.units.iter().cloned());
        planning.reads_alike(&self.planning, &answered)
    }

    /// Clears a refusal that only a newer schedule clears once `scheduled`, which leaves this round
    /// [standing](Self::stands), differs from the schedule the commit was refused under.
    fn follow(&mut self, scheduled: &ScheduledDomain) {
        if let Some(refused_under) = &self.refused
            && refused_under != scheduled
        {
            self.refused = None;
        }
    }

    /// The keys the transition's units claimed in its epoch, as their nodes answered.
    fn claimed(&self) -> u64 {
        let mut claimed: u64 = 0;
        for node in self.settled.values() {
            claimed = claimed
                .checked_add(node.claimed)
                .assured("a parametrizer's units claim fewer than 2^64 keys in one epoch");
        }
        claimed
    }

    /// Commits the transition's retirement, planned from `scheduled` and `planning`, which leave
    /// this round [standing](Self::stands). The commit depends on the keyed units and their runs as
    /// those inputs read them, which is how they read when the round asked.
    async fn retire(
        &self,
        service: &SessionServiceImpl,
        parametrizer: &ParametrizerName,
        scheduled: &ScheduledDomain,
        planning: &DomainPlanningInputs,
    ) -> error_stack::Result<(), ConsensusError> {
        let answered = planning.answered_by(self.units.iter().cloned());
        let retired = scheduled.with_partition_transition_retired(parametrizer);
        let planned = planning.placement_change(Some(&retired));
        let change = planning.depending_on(planned, &answered);
        service
            .inner
            .consensus
            .apply_automatic_domain_schedule(self.fence.clone(), change)
            .await
    }
}

/// What a pass leaves the next wait to wait for, besides the schedule, the leadership and the
/// answers.
#[derive(Default)]
struct RetirementWaits {
    /// A transaction is committing a domain whose transition every node answered.
    transactions: bool,
    /// Domains whose transition every node answered while an alteration holds them.
    guards: BTreeSet<DomainName>,
    /// A domain whose transition every node answered has its mutation lease held, by a command
    /// that stops or starts it or by another holder, which refuses the commit until it is given up.
    leases: bool,
    /// The Raft progress a refused commit waits for.
    block: Option<PlacementProposalBlock>,
    /// A commit's reads changed: one more pass plans the transition again at once.
    again: bool,
}

/// The input that ends a retirement wait.
#[derive(Debug)]
enum RetirementInput {
    Schedule,
    Transactions,
    Leadership,
    /// An alteration guard was released, or a domain's mutation lease changed.
    Released,
    Progress,
    Answer(NodeAnswer),
    /// One of the watched owners stopped: Raft, the schedule or the transaction store.
    Closed,
}

/// Waits for the first input that can let a retirement proceed: a schedule or leadership change,
/// an answer, and, while a pass left one owed, a commit's end, the end of a hold on a domain (an
/// alteration guard's release or a change of its mutation lease) or the Raft progress a refused
/// commit waits for. The caller registered for the schedule, the transactions and the leases before
/// its pass read them, so a change during the pass ends this wait at once.
async fn wait_for_retirement_input(
    schedule: &mut watch::Receiver<u64>,
    transactions: &mut watch::Receiver<u64>,
    leadership: impl Future<Output = bool>,
    answers: &mut FuturesUnordered<BoxFuture<'static, NodeAnswer>>,
    released: impl Future<Output = ()>,
    progress: impl Future<Output = bool>,
    waits: &RetirementWaits,
) -> RetirementInput {
    nervix_primitives::select! {
        changed = schedule.changed() => match changed {
            Ok(()) => RetirementInput::Schedule,
            Err(_) => RetirementInput::Closed,
        },
        changed = transactions.changed(), if waits.transactions => match changed {
            Ok(()) => RetirementInput::Transactions,
            Err(_) => RetirementInput::Closed,
        },
        open = leadership => if open {
            RetirementInput::Leadership
        } else {
            RetirementInput::Closed
        },
        Some(answer) = answers.next(), if !answers.is_empty() => RetirementInput::Answer(answer),
        () = released, if !waits.guards.is_empty() || waits.leases => RetirementInput::Released,
        unblocked = progress, if waits.block.is_some() => if unblocked {
            RetirementInput::Progress
        } else {
            RetirementInput::Closed
        },
    }
}

/// The questions the leader holds and the rounds they belong to.
#[derive(Default)]
struct Retirement {
    rounds: BTreeMap<TransitionKey, RetirementRound>,
    answers: FuturesUnordered<BoxFuture<'static, NodeAnswer>>,
    next_round: u64,
}

impl Retirement {
    /// Withdraws every question, as a node that does not lead or holds no transition does.
    fn withdraw_all(&mut self) {
        for round in std::mem::take(&mut self.rounds).into_values() {
            round.questions.cancel();
        }
    }

    /// Counts `answer` for its round, unless that round was replaced since it asked.
    fn take(&mut self, answer: NodeAnswer) {
        let NodeAnswer {
            key,
            round,
            node,
            settled,
        } = answer;
        let Some(settled) = settled else {
            return;
        };
        let Some(current) = self.rounds.get_mut(&key) else {
            return;
        };
        if current.number != round {
            return;
        }
        debug!(
            domain = key.domain.as_str(),
            parametrizer = key.parametrizer.as_str(),
            %node,
            "a node's units of a partition transition hold nothing outside their partition"
        );
        current.settled.insert(node, settled);
    }

    /// Takes every answer that already arrived, so a burst of answers costs one more pass.
    fn take_arrived(&mut self) {
        while let Some(Some(answer)) = self.answers.next().now_or_never() {
            self.take(answer);
        }
    }

    /// Starts a round about `key`'s transition in `epoch`, asking every node that runs a keyed unit
    /// at once.
    fn ask(
        &mut self,
        service: &SessionServiceImpl,
        key: &TransitionKey,
        epoch: PartitionEpochNumber,
        scheduled: &ScheduledDomain,
        planning: &DomainPlanningInputs,
        fence: AutomaticScheduleFence,
    ) -> RetirementRound {
        let number = self.next_round;
        self.next_round = self
            .next_round
            .checked_add(1)
            .assured("a leader starts fewer than 2^64 retirement rounds in one run");
        let units = SessionServiceImpl::keyed_units(scheduled, &key.parametrizer);
        let mut owners = BTreeMap::<ClusterNodeName, Vec<NodeUnitRef>>::new();
        let mut unowned = false;
        for unit in &units {
            let owner = scheduled
                .placement
                .unit(unit)
                .and_then(|placed| placed.primary_node.clone());
            match owner {
                Some(owner) => owners.entry(owner).or_default().push(unit.clone()),
                None => unowned = true,
            }
        }
        let questions = CancellationToken::new();
        if !unowned {
            for (node, units) in &owners {
                self.answers.push(Box::pin(ask_node(
                    service.clone(),
                    key.clone(),
                    number,
                    epoch,
                    node.clone(),
                    units.clone(),
                    questions.clone(),
                )));
            }
        }
        RetirementRound {
            number,
            epoch,
            planning: planning.clone(),
            fence,
            units,
            owners,
            unowned,
            settled: BTreeMap::new(),
            refused: None,
            questions,
        }
    }

    /// Asks `node` about `key`'s round again, after the run that answered ended.
    fn ask_again(
        &mut self,
        service: &SessionServiceImpl,
        key: &TransitionKey,
        node: &ClusterNodeName,
    ) {
        let Some(round) = self.rounds.get_mut(key) else {
            return;
        };
        let Some(units) = round.owners.get(node) else {
            return;
        };
        round.settled.remove(node);
        self.answers.push(Box::pin(ask_node(
            service.clone(),
            key.clone(),
            round.number,
            round.epoch,
            node.clone(),
            units.clone(),
            round.questions.clone(),
        )));
    }

    /// One pass: brings the rounds in line with the transitions the committed schedule holds, and
    /// commits the retirement of one transition every node answered for. A commit that succeeds
    /// changes the schedule, which wakes one more pass for the next transition.
    async fn pass(&mut self, service: &SessionServiceImpl, leads: bool) -> RetirementWaits {
        debug!(
            leads,
            rounds = self.rounds.len(),
            "a partition transition retirement pass"
        );
        let mut waits = RetirementWaits::default();
        let consensus = &service.inner.consensus;
        let holds_transition = leads
            && consensus
                .current_schedule()
                .await
                .domains
                .values()
                .any(|scheduled| {
                    scheduled
                        .schedule
                        .partition_epochs
                        .values()
                        .any(|epoch| epoch.transition.is_some())
                });
        if !holds_transition {
            self.withdraw_all();
            return waits;
        }
        let Ok(input) = consensus.automatic_schedule_input().await else {
            // Leadership ended as the pass began; its announcement wakes the next pass.
            self.withdraw_all();
            return waits;
        };
        self.follow_schedule(service, &input).await;
        if !self
            .rounds
            .values()
            .any(|round| round.answered() && round.refused.is_none())
        {
            return waits;
        }
        let Some(key) = self.retirable(service, &mut waits).await else {
            return waits;
        };
        self.retire_one(service, &input, &key, &mut waits).await;
        waits
    }

    /// Brings the rounds in line with the transitions `input`'s committed schedule holds. A round
    /// whose questions still [stand](RetirementRound::stands) keeps its questions and answers, a
    /// transition without one gets a new round under this leadership, and a round whose transition
    /// the schedule no longer holds withdraws its questions.
    async fn follow_schedule(
        &mut self,
        service: &SessionServiceImpl,
        input: &AutomaticScheduleInput,
    ) {
        let fence = input.fence();
        let mut held = BTreeSet::new();
        for (domain, scheduled) in &input.runtime_state().schedule.domains {
            for (parametrizer, epoch) in &scheduled.schedule.partition_epochs {
                nervix_primitives::task::consume_budget().await;
                if epoch.transition.is_none() {
                    continue;
                }
                let key = TransitionKey {
                    domain: domain.clone(),
                    parametrizer: parametrizer.clone(),
                };
                held.insert(key.clone());
                let Some(planning) = input.planning_inputs(domain) else {
                    if let Some(replaced) = self.rounds.remove(&key) {
                        replaced.questions.cancel();
                    }
                    continue;
                };
                let units = SessionServiceImpl::keyed_units(scheduled, parametrizer);
                if let Some(round) = self.rounds.get_mut(&key)
                    && round.stands(epoch.number, &units, &fence, planning)
                {
                    round.follow(scheduled);
                    continue;
                }
                if let Some(replaced) = self.rounds.remove(&key) {
                    replaced.questions.cancel();
                }
                let round = self.ask(
                    service,
                    &key,
                    epoch.number,
                    scheduled,
                    planning,
                    fence.clone(),
                );
                self.rounds.insert(key, round);
            }
        }
        self.rounds.retain(|key, round| {
            let holds = held.contains(key);
            if !holds {
                round.questions.cancel();
            }
            holds
        });
    }

    /// The first round every node answered that may commit now. A round whose domain a transaction
    /// is committing, an alteration holds or another holder's mutation lease holds waits for that
    /// to end, as `waits` records, and a node whose answering run ended is asked again.
    async fn retirable(
        &mut self,
        service: &SessionServiceImpl,
        waits: &mut RetirementWaits,
    ) -> Option<TransitionKey> {
        let consensus = &service.inner.consensus;
        let mut committing = BTreeSet::new();
        for transaction in consensus.current_transactions().await.into_values() {
            if let TransactionState::Committing(_) = transaction.state {
                committing.insert(transaction.domain);
            }
        }
        let mut ended_runs = Vec::new();
        let mut retirable = None;
        for (key, round) in &self.rounds {
            nervix_primitives::task::consume_budget().await;
            if !round.answered() || round.refused.is_some() {
                continue;
            }
            if committing.contains(&key.domain) {
                waits.transactions = true;
                continue;
            }
            if service.inner.runtime.domain_alter_is_active(&key.domain) {
                waits.guards.insert(key.domain.clone());
                continue;
            }
            // The commit is refused while anything else holds the domain's mutation lease.
            if consensus
                .current_domain_mutation(&key.domain)
                .await
                .is_some()
            {
                waits.leases = true;
                continue;
            }
            // An answer counts only while the run that gave it lasts.
            let mut ended = false;
            for (node, settled) in &round.settled {
                if let Some(run) = settled.run
                    && service.inner.interconnect.peer_run(node) != Some(run)
                {
                    ended_runs.push((key.clone(), node.clone()));
                    ended = true;
                }
            }
            if !ended {
                retirable = Some(key.clone());
                break;
            }
        }
        for (key, node) in ended_runs {
            self.ask_again(service, &key, &node);
        }
        retirable
    }

    /// Commits the retirement of `key`'s transition, planned from `input`, and records in `waits`
    /// what a refused commit waits for.
    async fn retire_one(
        &mut self,
        service: &SessionServiceImpl,
        input: &AutomaticScheduleInput,
        key: &TransitionKey,
        waits: &mut RetirementWaits,
    ) {
        let round = self
            .rounds
            .get(key)
            .assured("the retirable transition was just found among the rounds");
        let scheduled = input
            .runtime_state()
            .schedule
            .domain(&key.domain)
            .verified("the pass kept this round for a transition its input's schedule holds");
        let planning = input
            .planning_inputs(&key.domain)
            .verified("the pass kept this round for a domain its input holds planning inputs for");
        let retired = round
            .retire(service, &key.parametrizer, scheduled, planning)
            .await;
        let claimed = round.claimed();
        let epoch = round.epoch;
        match retired {
            Ok(()) => {
                info!(
                    domain = key.domain.as_str(),
                    parametrizer = key.parametrizer.as_str(),
                    epoch = epoch.get(),
                    claimed,
                    "retired a partition transition: every key lies in its partition"
                );
                if let Some(retired) = self.rounds.remove(key) {
                    retired.questions.cancel();
                }
            }
            Err(error) => {
                let refusal = Refusal::of(error.current_context());
                warn!(
                    domain = key.domain.as_str(),
                    parametrizer = key.parametrizer.as_str(),
                    refusal = refusal.label(),
                    error = %format_args!("{error:#}"),
                    "failed to retire a partition transition"
                );
                match refusal {
                    Refusal::Blocked(block) => waits.block = Some(block),
                    Refusal::Stale => waits.again = true,
                    Refusal::DomainChanging => {
                        waits.transactions = true;
                        waits.guards.insert(key.domain.clone());
                        waits.leases = true;
                    }
                    Refusal::Other => {
                        if let Some(round) = self.rounds.get_mut(key) {
                            round.refused = Some(scheduled.clone());
                        }
                    }
                }
            }
        }
    }
}

/// Asks `node` until it answers that its `units` hold, claim and park nothing outside their
/// partition in `epoch`, for as long as `withdrawn` lets it.
async fn ask_node(
    service: SessionServiceImpl,
    key: TransitionKey,
    round: u64,
    epoch: PartitionEpochNumber,
    node: ClusterNodeName,
    units: Vec<NodeUnitRef>,
    withdrawn: CancellationToken,
) -> NodeAnswer {
    let settled = withdrawn
        .run_until_cancelled(settled_node(&service, &key, epoch, &node, &units))
        .await;
    NodeAnswer {
        key,
        round,
        node,
        settled,
    }
}

/// The answer of `node` once its `units` settle. This node answers for its own units directly. A
/// question to a peer that ends without an answer is asked again once the drain exchange says so:
/// when the node is live again, or once the run the question reached ended. Nothing asks again on
/// a timer.
async fn settled_node(
    service: &SessionServiceImpl,
    key: &TransitionKey,
    epoch: PartitionEpochNumber,
    node: &ClusterNodeName,
    units: &[NodeUnitRef],
) -> SettledNode {
    if node == service.inner.consensus.local_node_id() {
        debug!(
            domain = key.domain.as_str(),
            parametrizer = key.parametrizer.as_str(),
            %node,
            epoch = epoch.get(),
            local = true,
            "asks a node whether its units hold keys outside their partition"
        );
        let status = service
            .inner
            .runtime
            .settled_partition_holdings(&key.domain, &key.parametrizer, epoch, units)
            .await;
        return SettledNode {
            run: None,
            claimed: status.claimed(),
        };
    }
    let mut ask_again = AskAgain::Now;
    loop {
        nervix_primitives::task::consume_budget().await;
        ask_again.wait(&service.inner.interconnect, node).await;
        debug!(
            domain = key.domain.as_str(),
            parametrizer = key.parametrizer.as_str(),
            %node,
            epoch = epoch.get(),
            local = false,
            "asks a node whether its units hold keys outside their partition"
        );
        let asked = service
            .ask_peer_drain(
                node,
                |coordination| PartitionTransitionDrainRequest {
                    coordination,
                    domain: key.domain.clone(),
                    parametrizer: key.parametrizer.clone(),
                    epoch,
                    units: units.to_vec(),
                },
                |_: PartitionTransitionDrainStatus| {},
            )
            .await;
        match asked.answer {
            Ok(status) if status.settles(units) => {
                return SettledNode {
                    run: asked.run,
                    claimed: status.claimed(),
                };
            }
            Ok(_) => {
                warn!(
                    domain = key.domain.as_str(),
                    parametrizer = key.parametrizer.as_str(),
                    %node,
                    "a node answered a partition transition question before its units settled"
                );
                ask_again = AskAgain::AfterRunEnds(asked.run);
            }
            Err(UnansweredDrain {
                report,
                ask_again: after,
            }) => {
                debug!(
                    domain = key.domain.as_str(),
                    parametrizer = key.parametrizer.as_str(),
                    %node,
                    error = %format_args!("{report:#}"),
                    "a partition transition question ended without an answer"
                );
                ask_again = after;
            }
        }
    }
}

/// Resolves once a hold that kept an answered transition from retiring may have ended:
/// `guard_released`, or a change of the domains' mutation leases when `leases` watches them. Never
/// resolves for neither.
async fn released_hold(
    guard_released: impl Future<Output = ()>,
    leases: Option<&mut watch::Receiver<u64>>,
) {
    let lease_changed = async {
        let Some(leases) = leases else {
            return pending::<()>().await;
        };
        if leases.changed().await.is_err() {
            // The store stopped with the node; the schedule's watch ends the task.
            pending::<()>().await;
        }
    };
    nervix_primitives::select! {
        () = guard_released => {}
        () = lease_changed => {}
    }
}

/// Resolves once the alteration guard of any of `domains` is released, and never for none.
async fn released_guard(service: &SessionServiceImpl, domains: &BTreeSet<DomainName>) {
    let mut releases = domains
        .iter()
        .map(|domain| service.inner.runtime.wait_for_domain_alter_release(domain))
        .collect::<FuturesUnordered<_>>();
    if releases.next().await.is_none() {
        pending::<()>().await;
    }
}

/// Retires each partition transition on the leader once every node that runs its keyed units
/// answered that they hold, claim and park nothing outside their partition. The task waits on
/// events only: the committed schedule, the leadership, the answers, and, while a retirement owes
/// one, a transaction's end, an alteration guard's release, a change of a domain's mutation lease
/// or the Raft progress a refused commit waits for. With no transition in the committed schedule it
/// asks nothing until the schedule or the leadership changes.
pub(in crate::application) async fn run(service: SessionServiceImpl, shutdown: CancellationToken) {
    let consensus = &service.inner.consensus;
    let local = consensus.local_node_id().clone();
    let mut schedule = consensus.subscribe_schedule();
    let mut transactions = consensus.subscribe_transactions();
    let mut leases = consensus.subscribe_domain_mutations();
    let mut topology = consensus.subscribe_topology();
    let mut proposals = consensus.subscribe_placement_proposal_progress();
    let mut retirement = Retirement::default();
    loop {
        nervix_primitives::task::consume_budget().await;
        // Registers for every input before the pass reads any of them.
        schedule.mark_unchanged();
        transactions.mark_unchanged();
        leases.mark_unchanged();
        proposals.before_attempt();
        let leads = topology
            .leader_tenure()
            .is_some_and(|tenure| tenure.leader_id() == &local);
        let waits = retirement.pass(&service, leads).await;
        if waits.again {
            continue;
        }
        let released = released_hold(
            released_guard(&service, &waits.guards),
            waits.leases.then_some(&mut leases),
        );
        let progress = async {
            match waits.block {
                Some(block) => proposals.changed(block).await,
                None => pending().await,
            }
        };
        let input = nervix_primitives::select! {
            biased;
            () = shutdown.cancelled() => break,
            input = wait_for_retirement_input(
                &mut schedule,
                &mut transactions,
                topology.changed(),
                &mut retirement.answers,
                released,
                progress,
                &waits,
            ) => input,
        };
        match input {
            RetirementInput::Answer(answer) => retirement.take(answer),
            RetirementInput::Closed => break,
            RetirementInput::Schedule
            | RetirementInput::Transactions
            | RetirementInput::Leadership
            | RetirementInput::Released
            | RetirementInput::Progress => {}
        }
        retirement.take_arrived();
    }
    retirement.withdraw_all();
}
