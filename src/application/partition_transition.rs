//! The control-plane side of a parametrizer's partition transitions: answering a peer's claim,
//! catalog and holdings requests, describing a parametrizer's epoch, and retiring a transition once
//! no unit holds a key outside its partition.
//!
//! Layer: control plane.
//!
//! - **Owns.** The interconnect handler for partition-transition requests, the gathering of each
//!   unit's move counts from every node owning a unit of a parametrizer's keyed entities,
//!   `DESCRIBE PARAMETRIZER` with those counts, and the leader's retirement of a transition whose
//!   holdings are all empty.
//! - **Depends on.** The committed schedule and its partition epochs, the interconnect, the
//!   runtime's published holdings and claim answers, and consensus's automatic schedule commit.
//! - **Must not know.** How a unit parks input, moves state or decides which keys it holds, and
//!   the keys themselves: the control plane reports a transition's progress by counts only.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
};

use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::TransactionState;
use nervix_interconnect::{
    PartitionTransitionAnswer, PartitionTransitionRequest, PartitionTransitionResponse,
    UnitPartitionHoldings,
};
use nervix_models::{
    BranchShares, ClusterNodeName, CreateParametrizer, DescribeParametrizer, DomainName,
    DomainNodeRef, ModelKind, NodeRef, NodeUnitRef, ParametrizerName, PartitionEpochNumber,
    PartitionTransitionTotals, ScheduledDomain, StateInspectionRejection, Unit,
    UnitPartitionCounts,
};
use tracing::{debug, info, warn};

use super::{
    AppError,
    command_result::{CommandRecordOutput, CommandResult},
    model_mutation::{command_error, command_ok},
    session_service::SessionServiceImpl,
};

mod describe_progress;
use describe_progress::ParametrizerProgress;

/// Why a parametrizer's holdings could not be read completely.
#[derive(Debug, thiserror::Error)]
pub(in crate::application) enum TransitionHoldingsError {
    #[error("node '{node}' did not answer for the units of parametrizer '{parametrizer}' it owns")]
    Unanswered {
        node: ClusterNodeName,
        parametrizer: ParametrizerName,
    },
    #[error("unit {unit:?} of {entity:?} has no owner in the committed schedule")]
    Unowned { entity: NodeRef, unit: Unit },
    #[error("unit {unit:?} of {entity:?} published no holdings in epoch {epoch}")]
    Unpublished {
        entity: NodeRef,
        unit: Unit,
        epoch: PartitionEpochNumber,
    },
}

/// What one unit of a parametrizer's keyed entities answered about its part of the transition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct UnitTransitionMoves {
    pub(in crate::application) unit: NodeUnitRef,
    /// The node the committed schedule runs the unit on, absent while no node runs it.
    pub(in crate::application) owner: Option<ClusterNodeName>,
    /// The unit's counts, or why they could not be read.
    pub(in crate::application) counts: Result<UnitPartitionCounts, StateInspectionRejection>,
}

impl UnitTransitionMoves {
    fn describe_line(&self) -> String {
        let owner = super::describe_output::placement_owner(self.owner.as_ref());
        let label = format!(
            "{} {}{}: owner={owner}",
            self.unit.node.kind.as_ref(),
            self.unit.node.identifier.as_str(),
            self.unit.unit.label_suffix(),
        );
        match self.counts {
            Ok(counts) => format!(
                "{label} held={} claiming={} waiting={} claimed={}",
                counts.held, counts.claiming, counts.waiting, counts.claimed
            ),
            Err(reason) => format!("{label} unavailable ({})", reason.as_ref()),
        }
    }
}

/// What every unit of a parametrizer's keyed entities answered, in entity and unit order, and the
/// first failure behind a unit whose counts could not be read.
#[derive(Debug)]
pub(in crate::application) struct TransitionMoves {
    pub(in crate::application) units: Vec<UnitTransitionMoves>,
    failure: Option<Report<TransitionHoldingsError>>,
}

impl TransitionMoves {
    /// The holdings of every unit summed, or the refusal of the first unit that did not answer.
    fn totals(&self) -> Result<PartitionTransitionTotals, StateInspectionRejection> {
        let mut sum = PartitionTransitionTotals::default();
        for unit in &self.units {
            let counts = unit.counts?;
            let pending = counts
                .pending()
                .assured("a unit holds and claims fewer than 2^64 keys at once");
            sum.pending = sum
                .pending
                .checked_add(pending)
                .assured("a parametrizer's units hold fewer than 2^64 keys in all");
            sum.claimed = sum
                .claimed
                .checked_add(counts.claimed)
                .assured("a parametrizer's units claim fewer than 2^64 keys in one epoch");
        }
        Ok(sum)
    }

    /// The holdings of every unit summed, which only counts once every unit answered.
    fn complete(self) -> error_stack::Result<PartitionTransitionTotals, TransitionHoldingsError> {
        if let Some(failure) = self.failure {
            return Err(failure);
        }
        let totals = self
            .totals()
            .verified("without a failure every unit answered its counts");
        Ok(totals)
    }

    /// The lines `DESCRIBE PARAMETRIZER` reports how far the transition has come with: the totals,
    /// then one line for each unit with its owner and its counts. Counts only, never a key.
    fn describe_lines(
        &self,
        totals: Result<PartitionTransitionTotals, StateInspectionRejection>,
    ) -> Vec<String> {
        let mut lines = Vec::from(totals_lines(totals));
        lines.extend(self.units.iter().map(UnitTransitionMoves::describe_line));
        lines
    }
}

fn totals_lines(
    totals: Result<PartitionTransitionTotals, StateInspectionRejection>,
) -> [String; 2] {
    match totals {
        Ok(totals) => [
            format!("keys pending: {}", totals.pending),
            format!("keys claimed: {}", totals.claimed),
        ],
        Err(reason) => [
            format!("keys pending: unavailable ({})", reason.as_ref()),
            format!("keys claimed: unavailable ({})", reason.as_ref()),
        ],
    }
}

/// What one owner node answered for the units it runs.
struct OwnerAnswer {
    owner: ClusterNodeName,
    answered: error_stack::Result<Vec<UnitPartitionHoldings>, TransitionHoldingsError>,
}

/// The counts of a transition's units while their owners answer: which owners to ask, and how
/// each answer, or its failure, becomes every unit's counts or typed refusal.
struct MovesGathering {
    pending: BTreeMap<ClusterNodeName, Vec<NodeUnitRef>>,
    units: Vec<UnitTransitionMoves>,
    failure: Option<Report<TransitionHoldingsError>>,
}

impl MovesGathering {
    /// Starts from every unit with the node that owns it, if any. A unit no node owns is refused
    /// as `owner_unavailable` at once.
    fn new(placed: impl IntoIterator<Item = (NodeUnitRef, Option<ClusterNodeName>)>) -> Self {
        let mut gathering = Self {
            pending: BTreeMap::new(),
            units: Vec::new(),
            failure: None,
        };
        for (unit, owner) in placed {
            match owner {
                Some(owner) => gathering.pending.entry(owner).or_default().push(unit),
                None => {
                    gathering.failure.get_or_insert_with(|| {
                        Report::new(TransitionHoldingsError::Unowned {
                            entity: unit.node.clone(),
                            unit: unit.unit,
                        })
                    });
                    gathering.units.push(UnitTransitionMoves {
                        unit,
                        owner: None,
                        counts: Err(StateInspectionRejection::OwnerUnavailable),
                    });
                }
            }
        }
        gathering
    }

    /// The nodes to ask, each once.
    fn owners(&self) -> impl Iterator<Item = &ClusterNodeName> {
        self.pending.keys()
    }

    /// Takes `owner`'s answer. Counts of a unit it does not own are ignored; a failed answer
    /// refuses every unit it owns as `owner_unavailable`.
    fn answer(&mut self, answer: OwnerAnswer) -> &[UnitTransitionMoves] {
        let OwnerAnswer { owner, answered } = answer;
        let Some(assigned) = self.pending.remove(&owner) else {
            return &[];
        };
        let first = self.units.len();
        self.units.reserve(assigned.len());
        match answered {
            Ok(holdings) => {
                let mut counts = BTreeMap::new();
                for holdings in holdings {
                    let unit = NodeUnitRef::new(holdings.entity, holdings.unit);
                    counts.insert(unit, holdings.counts);
                }
                for unit in assigned {
                    let counts = counts
                        .remove(&unit)
                        .ok_or(StateInspectionRejection::NotReady);
                    self.units.push(UnitTransitionMoves {
                        unit,
                        owner: Some(owner.clone()),
                        counts,
                    });
                }
            }
            Err(error) => {
                for unit in assigned {
                    self.units.push(UnitTransitionMoves {
                        unit,
                        owner: Some(owner.clone()),
                        counts: Err(StateInspectionRejection::OwnerUnavailable),
                    });
                }
                self.failure.get_or_insert(error);
            }
        }
        &self.units[first..]
    }

    /// Every unit with its counts or refusal. A unit its owner answered without is refused as
    /// `not_ready`: it has published nothing for `epoch` yet.
    fn finish(mut self, epoch: PartitionEpochNumber) -> TransitionMoves {
        self.units.sort_unstable_by(|a, b| a.unit.cmp(&b.unit));
        if self.failure.is_none()
            && let Some(missing) = self
                .units
                .iter()
                .find(|unit| unit.counts == Err(StateInspectionRejection::NotReady))
        {
            self.failure = Some(Report::new(TransitionHoldingsError::Unpublished {
                entity: missing.unit.node.clone(),
                unit: missing.unit.unit,
                epoch,
            }));
        }
        TransitionMoves {
            units: self.units,
            failure: self.failure,
        }
    }
}

impl SessionServiceImpl {
    /// Every unit of the entities of `scheduled` that keep state per key for `parametrizer`.
    fn keyed_units(
        scheduled: &ScheduledDomain,
        parametrizer: &ParametrizerName,
    ) -> BTreeSet<NodeUnitRef> {
        let mut units = BTreeSet::new();
        for placed in scheduled.nodes() {
            if placed.node.partition_parametrizer() != Some(parametrizer)
                || !placed.node.keeps_state_per_key()
            {
                continue;
            }
            for unit in placed.placement.units.keys() {
                units.insert(NodeUnitRef::new(placed.identity(), *unit));
            }
        }
        units
    }

    /// The holdings of every unit of `parametrizer`'s keyed entities in `scheduled`, from the node
    /// owning each, and summed. Every unit must answer for the sum to count.
    pub(in crate::application) async fn transition_holdings(
        &self,
        scheduled: &ScheduledDomain,
        parametrizer: &ParametrizerName,
        epoch: PartitionEpochNumber,
    ) -> error_stack::Result<PartitionTransitionTotals, TransitionHoldingsError> {
        self.transition_moves(scheduled, parametrizer, epoch, None)
            .await
            .complete()
    }

    /// Asks the node owning each unit of `parametrizer`'s keyed entities in `scheduled` for the
    /// unit's counts in `epoch`, every node at once. A node that does not answer, or a unit no node runs or that has
    /// published nothing yet, leaves its units without counts and the others still answer.
    async fn transition_moves(
        &self,
        scheduled: &ScheduledDomain,
        parametrizer: &ParametrizerName,
        epoch: PartitionEpochNumber,
        mut progress: Option<&mut ParametrizerProgress<'_, '_>>,
    ) -> TransitionMoves {
        let mut placed = Vec::new();
        for unit in Self::keyed_units(scheduled, parametrizer) {
            let owner = scheduled
                .placement
                .unit(&unit)
                .and_then(|placed| placed.primary_node.clone());
            placed.push((unit, owner));
        }
        let unit_count = placed.len();
        let mut gathering = MovesGathering::new(placed);
        if let Some(progress) = &mut progress {
            progress.start(unit_count).await;
            progress.owner(&gathering.units).await;
        }
        #[cfg(feature = "testing")]
        let describing = progress.is_some();
        let local = self.inner.consensus.local_node_id().clone();
        // Every owner is asked at once and none has a time limit: an owner that stays alive is
        // waited for, and one failure detection judges gone answers as unavailable.
        let mut asked = FuturesUnordered::new();
        for owner in gathering.owners().cloned() {
            let local = &local;
            asked.push(async move {
                let answered = if &owner == local {
                    Ok(self.inner.runtime.partition_transition_holdings(
                        scheduled.domain(),
                        parametrizer,
                        epoch,
                    ))
                } else {
                    self.owner_transition_holdings(&owner, scheduled.domain(), parametrizer, epoch)
                        .await
                };
                #[cfg(feature = "testing")]
                if describing {
                    self.inner
                        .runtime
                        .fault_injection()
                        .pause_parametrizer_holdings_answer_if_armed(
                            scheduled.domain(),
                            parametrizer,
                            &owner,
                        )
                        .await;
                }
                OwnerAnswer { owner, answered }
            });
        }
        while let Some(answer) = asked.next().await {
            nervix_primitives::task::consume_budget().await;
            let units = gathering.answer(answer);
            if let Some(progress) = &mut progress {
                progress.owner(units).await;
            }
        }
        gathering.finish(epoch)
    }

    /// The holdings every unit of `parametrizer`'s keyed entities that `owner` runs publishes in
    /// `epoch`, as `owner` answers them.
    async fn owner_transition_holdings(
        &self,
        owner: &ClusterNodeName,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        epoch: PartitionEpochNumber,
    ) -> error_stack::Result<Vec<UnitPartitionHoldings>, TransitionHoldingsError> {
        let unanswered = || TransitionHoldingsError::Unanswered {
            node: owner.clone(),
            parametrizer: parametrizer.clone(),
        };
        let response = self
            .inner
            .interconnect
            .request(
                owner,
                PartitionTransitionRequest::Holdings {
                    domain: domain.clone(),
                    parametrizer: parametrizer.clone(),
                    epoch,
                },
            )
            .await
            .change_context_lazy(unanswered)?;
        match response.result {
            Ok(PartitionTransitionAnswer::Holdings(holdings)) => Ok(holdings),
            Ok(_) | Err(_) => Err(Report::new(unanswered())),
        }
    }
}

/// The lines `DESCRIBE PARAMETRIZER` shows for how a layout divides the parametrizer's maximum: each
/// partition's share and, when an observed inherited count exceeds the maximum, the effective
/// maximum one branch per partition makes it.
fn push_branch_shares(lines: &mut Vec<String>, shares: BranchShares) {
    lines.push(format!("partition shares: {shares}"));
    if shares.exceeds_total() {
        lines.push(format!(
            "effective max branches: {} (the transport's {} partitions exceed max branches {}; \
             each holds one branch)",
            shares.effective_total(),
            shares.partitions().count(),
            shares.total()
        ));
    }
}

impl SessionServiceImpl {
    /// `DESCRIBE PARAMETRIZER`: the parametrizer's declaration, the partition epoch it executes in
    /// and, while keys placed under its previous count may lie outside their partition, that count
    /// and how far moving them has come. Its last line holds the parametrizer's labels, as every
    /// Model description shows its entity's.
    pub(in crate::application) async fn describe_parametrizer(
        &self,
        domain: &DomainName,
        describe: DescribeParametrizer,
        output: &mut CommandRecordOutput<'_>,
    ) -> CommandResult {
        let declaration = match self
            .inner
            .registry
            .get::<CreateParametrizer>(domain, &describe.parametrizer)
        {
            Ok(Some(declaration)) => declaration,
            Ok(None) => {
                return command_error(format!(
                    "parametrizer '{}' does not exist in domain '{}'",
                    describe.parametrizer.as_str(),
                    domain.as_str()
                ));
            }
            Err(error) => {
                return command_error(format!(
                    "failed to read parametrizer '{}' in domain '{}': {error:#}",
                    describe.parametrizer.as_str(),
                    domain.as_str()
                ));
            }
        };
        let schedule = self.inner.consensus.current_schedule().await;
        let scheduled = schedule.domain(domain);
        let domain_schedule = scheduled.map(|scheduled| &scheduled.schedule);
        let mut lines = vec![
            format!("parametrizer: {}", declaration.name.as_str()),
            format!("schema: {}", declaration.schema.as_str()),
            format!("ttl: {}", declaration.ttl),
            format!("max branches: {}", declaration.max_branches),
        ];
        if declaration.partitions.is_inherited() {
            lines.push(format!("partition declaration: {}", declaration.partitions));
            if let Some(layout) = domain_schedule.and_then(|schedule| {
                schedule
                    .partition_topology
                    .parametrizers
                    .get(&describe.parametrizer)
            }) {
                lines.push(format!("partitions: {}", layout.partitions().count()));
                lines.push(format!("external partitions: {}", layout.source_count()));
                let idle = layout
                    .idle_partitions()
                    .map(|index| index.to_string())
                    .collect::<Vec<_>>();
                let idle = if idle.is_empty() {
                    "none".to_owned()
                } else {
                    idle.join(", ")
                };
                lines.push(format!("idle partitions: {idle}"));
                push_branch_shares(
                    &mut lines,
                    BranchShares::new(declaration.max_branches, layout.partitions()),
                );
            } else {
                lines.push("partitions: awaiting topology".to_owned());
                lines.push("partition shares: awaiting topology".to_owned());
            }
        } else {
            lines.push(format!("partitions: {}", declaration.partitions));
            if let Some(layout) = declaration.partitions.direct_layout() {
                push_branch_shares(
                    &mut lines,
                    BranchShares::new(declaration.max_branches, layout),
                );
            }
        }
        match scheduled {
            None => {
                lines.push(format!("partition epoch: {}", PartitionEpochNumber::FIRST));
            }
            Some(scheduled) => {
                let domain_schedule = &scheduled.schedule;
                let epoch = domain_schedule.partition_epoch_of(&describe.parametrizer);
                lines.push(format!("partition epoch: {epoch}"));
                if let Some(transition) =
                    domain_schedule.partition_transition_of(&describe.parametrizer)
                {
                    lines.push(format!(
                        "previous partitions: {}",
                        transition.previous.count()
                    ));
                    lines.push(format!(
                        "previous partition shares: {}",
                        BranchShares::new(declaration.max_branches, transition.previous)
                    ));
                    let mut header = lines.clone();
                    super::describe_output::append_entity_label_lines(
                        &mut header,
                        &declaration.labels,
                    );
                    let entity = DomainNodeRef::node_in(
                        domain.clone(),
                        ModelKind::Parametrizer,
                        describe.parametrizer.clone(),
                    );
                    let max_entries = NonZeroUsize::new(self.session_limits().collection_entries())
                        .assured("the checked session collection limit is nonzero");
                    let mut progress =
                        ParametrizerProgress::new(entity, header, max_entries, output);
                    let moves = self
                        .transition_moves(
                            scheduled,
                            &describe.parametrizer,
                            epoch,
                            Some(&mut progress),
                        )
                        .await;
                    let totals = moves.totals();
                    progress.totals(totals).await;
                    if let Some(failure) = &moves.failure {
                        debug!(
                            domain = domain.as_str(),
                            parametrizer = describe.parametrizer.as_str(),
                            error = %format_args!("{failure:#}"),
                            "a partition transition's progress is not known for every unit"
                        );
                    }
                    lines.extend(moves.describe_lines(totals));
                }
            }
        }
        super::describe_output::append_entity_label_lines(&mut lines, &declaration.labels);
        command_ok(lines.join("\n"))
    }
}

impl SessionServiceImpl {
    /// Answers a peer's partition-transition requests from this node's runtime: a holder's
    /// release or forget of one key, a catalog page of the keys one unit holds for a claimant, and
    /// the holdings of every unit of a parametrizer this node owns.
    pub(super) fn register_partition_transition_handler(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<PartitionTransitionRequest, _, _>(move |_context, request| {
                let service = service.clone();
                async move {
                    PartitionTransitionResponse {
                        result: service
                            .inner
                            .runtime
                            .answer_partition_transition(request)
                            .await,
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)
    }
}

impl SessionServiceImpl {
    /// Starts the task through which the leader retires each partition transition once no unit of
    /// its parametrizer holds or claims a key outside its partition. It checks at the node's state
    /// snapshot interval, the cadence at which a moved key's state settles where it moved.
    pub(super) fn register_partition_transition_retirement(
        &self,
        shutdown: nervix_primitives::sync::CancellationToken,
    ) {
        let service = self.clone();
        self.inner.service_tasks.spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let interval = service.inner.runtime.state_snapshot_interval();
                nervix_primitives::select! {
                    _ = shutdown.cancelled() => break,
                    _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "The leader asks whether any key still lies outside its partition. https://app.clickup.com/t/86bd9gpjy", nervix_primitives::time::sleep(interval)) => {}
                }
                service.retire_partition_transitions().await;
            }
        });
    }

    /// On the leader, commits the retirement of the first transition whose holdings are all empty.
    /// One retirement commits per pass, so the next pass reads the schedule it produced. A domain
    /// that a transaction is committing or an alteration holds is left to a later pass, as every
    /// automatic schedule change leaves it.
    async fn retire_partition_transitions(&self) {
        let Ok(input) = self.inner.consensus.automatic_schedule_input().await else {
            // Only the leader retires a transition.
            return;
        };
        let mut committing = BTreeSet::new();
        for transaction in self
            .inner
            .consensus
            .current_transactions()
            .await
            .into_values()
        {
            if let TransactionState::Committing(_) = transaction.state {
                committing.insert(transaction.domain);
            }
        }
        for (domain, scheduled) in &input.runtime_state().schedule.domains {
            if committing.contains(domain) || self.inner.runtime.domain_alter_is_active(domain) {
                continue;
            }
            for (parametrizer, epoch) in &scheduled.schedule.partition_epochs {
                nervix_primitives::task::consume_budget().await;
                if epoch.transition.is_none() {
                    continue;
                }
                let holdings = match self
                    .transition_holdings(scheduled, parametrizer, epoch.number)
                    .await
                {
                    Ok(holdings) => holdings,
                    Err(error) => {
                        debug!(
                            domain = domain.as_str(),
                            parametrizer = parametrizer.as_str(),
                            error = %format_args!("{error:#}"),
                            "a partition transition's holdings are not all known yet"
                        );
                        continue;
                    }
                };
                if holdings.pending != 0 {
                    continue;
                }
                let Some(inputs) = input.planning_inputs(domain) else {
                    continue;
                };
                // Every unit's owner answered that it holds no key outside its partition. Where the
                // units are and which runs own them is part of that answer.
                let answered = inputs.answered_by(Self::keyed_units(scheduled, parametrizer));
                let retired = scheduled.with_partition_transition_retired(parametrizer);
                let planned = inputs.placement_change(Some(&retired));
                let change = inputs.depending_on(planned, &answered);
                match self
                    .inner
                    .consensus
                    .apply_automatic_domain_schedule(input.fence(), change)
                    .await
                {
                    Ok(()) => info!(
                        domain = domain.as_str(),
                        parametrizer = parametrizer.as_str(),
                        epoch = epoch.number.get(),
                        claimed = holdings.claimed,
                        "retired a partition transition: every key lies in its partition"
                    ),
                    Err(error) => warn!(
                        domain = domain.as_str(),
                        parametrizer = parametrizer.as_str(),
                        error = %format_args!("{error:#}"),
                        "failed to retire a partition transition; the next pass tries again"
                    ),
                }
                return;
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{ModelKind, ModelName};

    use super::*;

    fn moves(
        kind: ModelKind,
        name: &str,
        partition: u32,
        owner: Option<&str>,
        counts: Result<UnitPartitionCounts, StateInspectionRejection>,
    ) -> UnitTransitionMoves {
        let identifier = ModelName::parse(name).assured("the fixture name is valid");
        let owner = owner
            .map(|owner| ClusterNodeName::parse(owner).assured("the fixture node name is valid"));
        UnitTransitionMoves {
            unit: NodeUnitRef::new(NodeRef::new(kind, identifier), Unit::partition(partition)),
            owner,
            counts,
        }
    }

    fn counts(held: u64, claiming: u64, waiting: u64, claimed: u64) -> UnitPartitionCounts {
        UnitPartitionCounts {
            held,
            claiming,
            waiting,
            claimed,
        }
    }

    #[test]
    fn a_transition_reports_its_totals_and_every_units_counts_with_its_owner() {
        let report = TransitionMoves {
            units: vec![
                moves(
                    ModelKind::Deduplicator,
                    "seen",
                    1,
                    Some("node-2"),
                    Ok(counts(2, 0, 0, 1)),
                ),
                moves(
                    ModelKind::Deduplicator,
                    "seen",
                    5,
                    Some("node-3"),
                    Ok(counts(0, 1, 1, 4)),
                ),
                moves(
                    ModelKind::Relay,
                    "profiles",
                    2,
                    Some("node-1"),
                    Ok(counts(0, 0, 0, 5)),
                ),
            ],
            failure: None,
        };
        assert_eq!(
            report.describe_lines(report.totals()),
            vec![
                "keys pending: 3",
                "keys claimed: 10",
                "deduplicator seen partition 1: owner=node-2 held=2 claiming=0 waiting=0 claimed=1",
                "deduplicator seen partition 5: owner=node-3 held=0 claiming=1 waiting=1 claimed=4",
                "relay profiles partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=5",
            ]
        );
        assert_eq!(
            report.complete().assured("every unit answered"),
            PartitionTransitionTotals {
                pending: 3,
                claimed: 10
            }
        );
    }

    #[test]
    fn a_unit_that_cannot_answer_reports_its_refusal_and_the_totals_are_unavailable() {
        let report = TransitionMoves {
            units: vec![
                moves(
                    ModelKind::WindowProcessor,
                    "recent",
                    0,
                    Some("node-1"),
                    Ok(counts(1, 0, 0, 0)),
                ),
                moves(
                    ModelKind::WindowProcessor,
                    "recent",
                    1,
                    None,
                    Err(StateInspectionRejection::OwnerUnavailable),
                ),
                moves(
                    ModelKind::WindowProcessor,
                    "recent",
                    2,
                    Some("node-2"),
                    Err(StateInspectionRejection::NotReady),
                ),
            ],
            failure: Some(Report::new(TransitionHoldingsError::Unowned {
                entity: NodeRef::new(
                    ModelKind::WindowProcessor,
                    ModelName::parse("recent").assured("the fixture name is valid"),
                ),
                unit: Unit::partition(1),
            })),
        };
        assert_eq!(
            report.describe_lines(report.totals()),
            vec![
                "keys pending: unavailable (owner_unavailable)",
                "keys claimed: unavailable (owner_unavailable)",
                "window_processor recent partition 0: owner=node-1 held=1 claiming=0 waiting=0 \
                 claimed=0",
                "window_processor recent partition 1: owner=- unavailable (owner_unavailable)",
                "window_processor recent partition 2: owner=node-2 unavailable (not_ready)",
            ]
        );
        assert!(
            report.complete().is_err(),
            "a sum without every unit does not count"
        );
    }

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).assured("the fixture node name is valid")
    }

    fn unit(name: &str, partition: u32) -> NodeUnitRef {
        let identifier = ModelName::parse(name).assured("the fixture name is valid");
        NodeUnitRef::new(
            NodeRef::new(ModelKind::Deduplicator, identifier),
            Unit::partition(partition),
        )
    }

    fn holdings(unit: &NodeUnitRef, counts: UnitPartitionCounts) -> UnitPartitionHoldings {
        UnitPartitionHoldings {
            entity: unit.node.clone(),
            unit: unit.unit,
            counts,
        }
    }

    #[test]
    fn every_owner_is_asked_once_and_each_unit_takes_only_its_own_owners_counts() {
        let first = unit("seen", 0);
        let second = unit("seen", 1);
        let third = unit("seen", 2);
        let mut gathering = MovesGathering::new([
            (first.clone(), Some(node("node-1"))),
            (second.clone(), Some(node("node-2"))),
            (third.clone(), Some(node("node-1"))),
        ]);
        assert_eq!(
            gathering.owners().cloned().collect::<BTreeSet<_>>(),
            BTreeSet::from([node("node-1"), node("node-2")])
        );

        // node-1 also reports a unit node-2 owns; the schedule's owner decides whose counts count.
        gathering.answer(OwnerAnswer {
            owner: node("node-1"),
            answered: Ok(vec![
                holdings(&first, counts(1, 0, 0, 0)),
                holdings(&second, counts(9, 9, 9, 9)),
                holdings(&third, counts(0, 1, 1, 0)),
            ]),
        });
        gathering.answer(OwnerAnswer {
            owner: node("node-2"),
            answered: Ok(vec![holdings(&second, counts(0, 0, 0, 2))]),
        });
        let moves = gathering.finish(PartitionEpochNumber::FIRST);

        assert!(moves.failure.is_none(), "every unit answered");
        let expected = vec![
            UnitTransitionMoves {
                unit: first,
                owner: Some(node("node-1")),
                counts: Ok(counts(1, 0, 0, 0)),
            },
            UnitTransitionMoves {
                unit: second,
                owner: Some(node("node-2")),
                counts: Ok(counts(0, 0, 0, 2)),
            },
            UnitTransitionMoves {
                unit: third,
                owner: Some(node("node-1")),
                counts: Ok(counts(0, 1, 1, 0)),
            },
        ];
        assert_eq!(moves.units, expected);
    }

    #[test]
    fn an_unowned_unit_a_failed_owner_and_an_unpublished_unit_each_report_their_refusal() {
        let unowned = unit("seen", 0);
        let failed = unit("seen", 1);
        let unpublished = unit("seen", 2);
        let answered = unit("seen", 3);
        let mut gathering = MovesGathering::new([
            (unowned.clone(), None),
            (failed.clone(), Some(node("node-2"))),
            (unpublished.clone(), Some(node("node-1"))),
            (answered.clone(), Some(node("node-1"))),
        ]);
        assert_eq!(
            gathering.owners().cloned().collect::<BTreeSet<_>>(),
            BTreeSet::from([node("node-1"), node("node-2")]),
            "a unit without an owner asks no node"
        );
        gathering.answer(OwnerAnswer {
            owner: node("node-2"),
            answered: Err(Report::new(TransitionHoldingsError::Unanswered {
                node: node("node-2"),
                parametrizer: ParametrizerName::parse("by_tenant")
                    .assured("the fixture name is valid"),
            })),
        });
        gathering.answer(OwnerAnswer {
            owner: node("node-1"),
            answered: Ok(vec![holdings(&answered, counts(0, 0, 0, 3))]),
        });
        let moves = gathering.finish(PartitionEpochNumber::FIRST);

        let expected = vec![
            UnitTransitionMoves {
                unit: unowned,
                owner: None,
                counts: Err(StateInspectionRejection::OwnerUnavailable),
            },
            UnitTransitionMoves {
                unit: failed,
                owner: Some(node("node-2")),
                counts: Err(StateInspectionRejection::OwnerUnavailable),
            },
            UnitTransitionMoves {
                unit: unpublished,
                owner: Some(node("node-1")),
                counts: Err(StateInspectionRejection::NotReady),
            },
            UnitTransitionMoves {
                unit: answered,
                owner: Some(node("node-1")),
                counts: Ok(counts(0, 0, 0, 3)),
            },
        ];
        assert_eq!(moves.units, expected);
        let failure = moves.failure.as_ref().assured("a refused unit records why");
        assert!(
            matches!(
                failure.current_context(),
                TransitionHoldingsError::Unowned { .. }
            ),
            "the first failure met is kept: the unit without an owner"
        );
        assert!(
            moves.complete().is_err(),
            "retirement never counts a refused unit"
        );
    }
}
