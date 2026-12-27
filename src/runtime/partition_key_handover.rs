//! The wait of a unit that still has the state of a key whose branch goes on in another partition.
//!
//! While a topic grows, older records of a key can arrive in the partition the key leaves although
//! newer ones already moved the key's branch to another partition. The former partition then begins
//! the key anew. Its unit may still have the state of the branch that moved, which the unit of the
//! other partition has yet to take over. Nothing of the new branch runs in the unit before that,
//! since it would end the state for good.
//!
//! Layer: data plane.
//!
//! - **Owns.** When a unit that has another partition's copy of a key goes on with the key itself,
//!   and what else ends its wait for that; the request that the unit the copy belongs to takes it
//!   over; and handing that request to the unit it names.
//! - **Depends on.** Where a copy of a key's state belongs by the branch tables of the partitions,
//!   the units' published holdings, the installed revisions, the runs of the other nodes, which of
//!   the units' owners are lost and which units a swap here ends because they were taken away.
//! - **Must not know.** How a unit keeps, releases or claims a copy, what the copy consists of,
//!   Plexus text, consensus, or when a transition retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit waits for each key it holds for another partition once per partition \
                  transition, before the first input of the key that it runs"
    )
)]

use std::ops::ControlFlow;

use error_stack::{Report, ResultExt as _};
use nervix_interconnect::{
    PartitionClaimSubject, PartitionKeyDemandRequest, RemoteOperationFailure,
};
use nervix_models::{
    ClusterNodeName, DomainName, DomainNodeUnitRef, ModelKind, NodeRef, PartitionEpochNumber, Unit,
};
use nervix_primitives::sync::{Arc, CancellationToken, Mutex, watch};
use nervix_recovery::NoReceiver as _;
use tracing::warn;

use super::{
    BranchKey, BranchScope, ProcessorNodeCommand, Runtime,
    lost_owners::LOST_OWNER_REFUSAL,
    materialized_partition_moves::RelayStateCommand,
    parametrizer_partition::copy_home::{CopyHome, HeldCopy, UsedBranch},
    partition_claims::{PartitionClaimError, UnitPartitionTransition, revision_changed},
    partition_holdings::claimed_key,
    units_taken_away::TAKEN_AWAY_REFUSAL,
};

/// A key whose holder waits until the unit the key belongs to has taken its state over.
pub(super) struct DemandedKey {
    /// The epoch the holder waits in.
    pub(super) epoch: PartitionEpochNumber,
    pub(super) key: BranchKey,
    pub(super) holder: Unit,
}

/// What the waits of one unit share.
pub(super) struct KeyHandovers {
    domain: DomainName,
    entity: NodeRef,
    transition: UnitPartitionTransition,
    /// Held by the wait that reads branch tables, so that each table this node has not seen is read
    /// once, however many keys wait for it.
    table_reads: Mutex<()>,
}

impl KeyHandovers {
    /// What the waits of the unit of `entity` that `transition` names share.
    pub(super) fn of(
        domain: DomainName,
        entity: NodeRef,
        transition: UnitPartitionTransition,
    ) -> Arc<Self> {
        Arc::new(Self {
            domain,
            entity,
            transition,
            table_reads: Mutex::new(()),
        })
    }
}

/// How a unit's wait for a key it holds ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HandoverEnd {
    /// The unit goes on with the key itself. The unit that the key's branch belongs to has taken the
    /// copy over, and this node has stored that this one gave it away. Or no other partition goes on
    /// with that branch any more.
    GoesOn,
    /// Nobody is sure to take the copy over before this node ends, because the owner of a unit that
    /// has to take part is lost. The copy stays in the unit for its next start.
    Abandoned,
    /// The unit was taken from this node, which has yet to end it. Whoever takes the key over asks
    /// the unit's next owner to forget its copy, so nothing tells this one that the key left. The
    /// copy stays in the unit until that ends.
    TakenAway,
}

impl HandoverEnd {
    /// Why the unit refuses the input that waited for the key, unless it goes on with the key
    /// itself.
    pub(super) const fn refusal(self) -> Option<&'static str> {
        match self {
            Self::GoesOn => None,
            Self::Abandoned => Some(LOST_OWNER_REFUSAL),
            Self::TakenAway => Some(TAKEN_AWAY_REFUSAL),
        }
    }
}

/// A key whose wait ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct EndedHandover {
    pub(super) key: BranchKey,
    pub(super) end: HandoverEnd,
}

/// One key whose state a unit may have for another partition.
pub(super) struct KeyHandover {
    runtime: Runtime,
    unit: Arc<KeyHandovers>,
    key: BranchKey,
    /// The copy the unit had when input of the key came.
    copy: HeldCopy,
}

impl KeyHandover {
    pub(super) fn new(
        runtime: Runtime,
        unit: Arc<KeyHandovers>,
        key: BranchKey,
        copy: HeldCopy,
    ) -> Self {
        Self {
            runtime,
            unit,
            key,
            copy,
        }
    }

    /// Waits until the unit may go on with the key itself, until nobody is sure to take the copy
    /// over any more, or until a swap ends the unit because it was taken from this node.
    ///
    /// The wait has no limit of its own: it ends with the unit's part in the transition. Before the
    /// other unit takes the key over, it asks the owner of every unit of the graph node for the key.
    /// So the wait is given up once one of them left the cluster while no other node can take its
    /// units over, or once a unit has no owner any more for that reason. Either happens only when
    /// every node stops.
    ///
    /// The swap waits for everything this unit holds, and for the relay in front of it, whose last
    /// rows may find no room behind the input that waits here. So the wait ends as the swap begins,
    /// and one that begins later, for such a row, ends at once.
    pub(super) async fn finished(self) -> EndedHandover {
        let unit = self.held_unit();
        let end = nervix_primitives::select! {
            biased;
            end = self.settled() => end,
            () = self.runtime.inner.units_taken_away.until_named(&unit) => HandoverEnd::TakenAway,
        };
        EndedHandover { key: self.key, end }
    }

    /// Prompts the new partition's unit to claim this moved branch right away, even when no record
    /// arrives to drive the claim. Unlike [`Self::finished`], this also waits through the brief
    /// window while the former partition marks the key draining (`GivenAway`) before the new
    /// partition publishes `Placed`, and refreshes peer tables once if cached views still look
    /// empty after the former partition drops the key.
    pub(super) async fn hand_over_moved_branch(self) -> EndedHandover {
        let unit = self.held_unit();
        let end = nervix_primitives::select! {
            biased;
            end = self.settled_moved_branch() => end,
            () = self.runtime.inner.units_taken_away.until_named(&unit) => HandoverEnd::TakenAway,
        };
        EndedHandover { key: self.key, end }
    }

    async fn settled_moved_branch(&self) -> HandoverEnd {
        let mut holdings = self.runtime.inner.partition_holdings.subscribe();
        let mut revisions = self.runtime.installed_revisions(&self.unit.domain);
        let mut own_table = self.runtime.branch_partition_changes(
            &self.unit.domain,
            &self.unit.transition.parametrizer,
            self.unit.transition.unit,
        );
        let mut refreshed_others = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            holdings.mark_unchanged();
            if let Some(revisions) = revisions.as_mut() {
                revisions.mark_unchanged();
            }
            if let Some(table) = own_table.as_mut() {
                table.mark_unchanged();
            }
            if !self.is_held() {
                return HandoverEnd::GoesOn;
            }
            match self.home() {
                CopyHome::Here => return HandoverEnd::GoesOn,
                CopyHome::Unplaced => {
                    if let HeldCopy::Branch(incarnation) = self.copy
                        && self.runtime.own_partition_is_giving_away(
                            &self.unit.domain,
                            &self.unit.transition,
                            &self.key,
                            incarnation,
                        )
                    {
                        // The former partition is mid-transfer (`draining = true`); wait for its
                        // table or our holdings to advance rather than giving up prematurely.
                        if let Some(table) = own_table.as_mut() {
                            nervix_primitives::select! {
                                biased;
                                _ = table.changed() => {}
                                _ = holdings.changed() => {}
                                () = revision_changed(&mut revisions) => {}
                            }
                            continue;
                        }
                    }
                    if !refreshed_others {
                        refreshed_others = true;
                        let _turn = self.unit.table_reads.lock().await;
                        self.runtime
                            .refresh_other_tables(
                                &self.unit.domain,
                                &self.unit.transition,
                                &self.key,
                            )
                            .await;
                        continue;
                    }
                    return HandoverEnd::GoesOn;
                }
                CopyHome::Unread(unit) => {
                    if self.read_tables().await {
                        continue;
                    }
                    let KeyHandovers {
                        domain, transition, ..
                    } = self.unit.as_ref();
                    if self.runtime.table_is_lost(domain, transition, unit) {
                        return HandoverEnd::Abandoned;
                    }
                    self.runtime.until_table_is_read_again().await;
                }
                CopyHome::Elsewhere(used) => {
                    refreshed_others = false;
                    let KeyHandovers { domain, entity, .. } = self.unit.as_ref();
                    let owners = || self.runtime.partition_unit_owners(domain, entity, |_| true);
                    let flow = nervix_primitives::select! {
                        biased;
                        flow = self.until_changed(used, &mut holdings, &mut revisions) => flow,
                        () = self.runtime.until_owner_is_lost(owners) => {
                            ControlFlow::Break(HandoverEnd::Abandoned)
                        }
                    };
                    if let ControlFlow::Break(end) = flow {
                        return end;
                    }
                }
            }
        }
    }

    /// The unit that has the copy.
    fn held_unit(&self) -> DomainNodeUnitRef {
        let KeyHandovers {
            domain,
            entity,
            transition,
            ..
        } = self.unit.as_ref();
        DomainNodeUnitRef::new(entity.in_domain(domain), transition.unit)
    }

    /// Resolves once the unit may go on with the key itself, or nobody is sure to take the copy over
    /// any more.
    async fn settled(&self) -> HandoverEnd {
        // Subscribed before anything they announce is read, so that no change is missed.
        let mut holdings = self.runtime.inner.partition_holdings.subscribe();
        let mut revisions = self.runtime.installed_revisions(&self.unit.domain);
        loop {
            nervix_primitives::task::consume_budget().await;
            holdings.mark_unchanged();
            if let Some(revisions) = revisions.as_mut() {
                revisions.mark_unchanged();
            }
            if !self.is_held() {
                return HandoverEnd::GoesOn;
            }
            match self.home() {
                CopyHome::Here | CopyHome::Unplaced => return HandoverEnd::GoesOn,
                CopyHome::Unread(unit) => {
                    if self.read_tables().await {
                        continue;
                    }
                    let KeyHandovers {
                        domain, transition, ..
                    } = self.unit.as_ref();
                    if self.runtime.table_is_lost(domain, transition, unit) {
                        return HandoverEnd::Abandoned;
                    }
                    self.runtime.until_table_is_read_again().await;
                }
                CopyHome::Elsewhere(used) => {
                    let KeyHandovers { domain, entity, .. } = self.unit.as_ref();
                    let owners = || self.runtime.partition_unit_owners(domain, entity, |_| true);
                    let flow = nervix_primitives::select! {
                        biased;
                        flow = self.until_changed(used, &mut holdings, &mut revisions) => flow,
                        () = self.runtime.until_owner_is_lost(owners) => {
                            ControlFlow::Break(HandoverEnd::Abandoned)
                        }
                    };
                    if let ControlFlow::Break(end) = flow {
                        return end;
                    }
                }
            }
        }
    }

    /// Whether the unit still publishes the key as one it holds outside its partition. It does until
    /// its node has stored that the copy is gone.
    fn is_held(&self) -> bool {
        self.runtime.inner.partition_holdings.misplaces(
            &self.held_unit(),
            self.unit.transition.epoch,
            &self.key.fingerprint(),
        )
    }

    fn home(&self) -> CopyHome {
        self.runtime.copy_home(
            &self.unit.domain,
            &self.unit.transition,
            &self.key,
            self.copy,
        )
    }

    /// Reads the tables this node has not seen, unless another wait of the unit reads them already:
    /// then it goes by what that one read. Returns whether every owner that was asked answered.
    async fn read_tables(&self) -> bool {
        let _turn = self.unit.table_reads.lock().await;
        self.runtime
            .read_unread_tables(
                &self.unit.domain,
                &self.unit.transition,
                &self.key,
                self.copy,
            )
            .await
    }

    /// Has the unit of the partition that goes on with the copy's branch, as `used` names it, take
    /// the copy over. Continues once the copy left this unit or anything changed that decides what
    /// this one waits for, and breaks once the demand found the owner of that unit lost.
    async fn until_changed(
        &self,
        used: UsedBranch,
        holdings: &mut watch::Receiver<()>,
        revisions: &mut Option<watch::Receiver<u64>>,
    ) -> ControlFlow<HandoverEnd> {
        let table = self.runtime.branch_partition_changes(
            &self.unit.domain,
            &self.unit.transition.parametrizer,
            used.unit,
        );
        let Some(mut table) = table else {
            // The partition left this node since its table was read, so the table counts as unread.
            return ControlFlow::Continue(());
        };
        nervix_primitives::select! {
            biased;
            () = self.until_left(holdings) => ControlFlow::Continue(()),
            () = self.until_given_up(used, &mut table) => ControlFlow::Continue(()),
            () = revision_changed(revisions) => ControlFlow::Continue(()),
            flow = self.demand_until_lost(used) => flow,
        }
    }

    /// Resolves once this node has stored that the unit no longer has the copy.
    async fn until_left(&self, holdings: &mut watch::Receiver<()>) {
        while self.is_held() {
            nervix_primitives::task::consume_budget().await;
            if holdings.changed().await.is_err() {
                // The registry ends with its node, which ends this wait's unit.
                std::future::pending::<()>().await;
            }
        }
    }

    /// Resolves once the partition that `used` names no longer goes on with that branch, or another
    /// owner has its table.
    async fn until_given_up(&self, used: UsedBranch, table: &mut watch::Receiver<u64>) {
        let KeyHandovers {
            domain, transition, ..
        } = self.unit.as_ref();
        while self.runtime.goes_on(domain, transition, &self.key, used) {
            nervix_primitives::task::consume_budget().await;
            if table.changed().await.is_err() {
                return;
            }
        }
    }

    /// Asks the unit of the partition `used` names to take the copy over. Continues once that unit
    /// may have lost the request with its node, and breaks when the unit's owner is lost. A request
    /// that cannot be made leaves this wait to everything else that ends it.
    async fn demand_until_lost(&self, used: UsedBranch) -> ControlFlow<HandoverEnd> {
        let KeyHandovers {
            domain,
            entity,
            transition,
            ..
        } = self.unit.as_ref();
        let in_use = self
            .runtime
            .key_in_use(domain, transition, used.unit, &self.key);
        let Some(in_use) = in_use else {
            // The table changed since it was read.
            return ControlFlow::Continue(());
        };
        let subject = PartitionClaimSubject {
            domain: domain.clone(),
            entity: entity.clone(),
            epoch: transition.epoch,
            holder: transition.unit,
            claimant: used.unit,
        };
        // Whatever ends this wait drops the request with it.
        let ended = CancellationToken::new();
        let demanded = self
            .runtime
            .until_partition_step(domain, entity, &ended, || {
                self.runtime.demand_partition_key(&subject, &in_use.key)
            })
            .await;
        match demanded {
            Some(Ok(demanded)) => {
                self.runtime.until_demand_is_lost(demanded).await;
                ControlFlow::Continue(())
            }
            Some(Err(error)) if error.current_context().is_a_lost_owner() => {
                ControlFlow::Break(HandoverEnd::Abandoned)
            }
            Some(Err(error)) => {
                warn!(
                    domain = domain.as_str(),
                    entity = entity.identifier.as_str(),
                    branch = %BranchScope::from(&Some(self.key.clone())),
                    error = %format_args!("{error:#}"),
                    "the unit a held key belongs to cannot be asked to take it over; the key's \
                     input waits until that unit claims the key by itself"
                );
                std::future::pending().await
            }
            None => std::future::pending().await,
        }
    }
}

/// The node that took a demand, whose unit has it only as long as that node runs.
enum TakenDemand {
    /// This node, which ends with the wait.
    Here,
    /// Another node, with the run of it that answered while membership lists the node.
    Remote {
        owner: ClusterNodeName,
        run: Option<u64>,
    },
}

impl Runtime {
    /// Asks the unit that `subject` names as the claimant to take `key` over from its holder.
    async fn demand_partition_key(
        &self,
        subject: &PartitionClaimSubject,
        key: &BranchKey,
    ) -> error_stack::Result<TakenDemand, PartitionClaimError> {
        let unit = subject.claimant;
        let owner = self.partition_unit_owner(&subject.domain, &subject.entity, unit)?;
        let request = PartitionKeyDemandRequest {
            subject: subject.clone(),
            key: BranchKey::to_remote_key(&Some(key.clone())),
        };
        let refused = |failure| {
            Report::new(PartitionClaimError::Refused {
                entity: subject.entity.clone(),
                unit,
                failure,
            })
        };
        let dispatcher = match self.inner.remote_dispatcher.load_full() {
            Some(dispatcher) if &owner != dispatcher.local_node_id() => dispatcher,
            Some(_) | None => {
                self.answer_partition_key_demand(request).map_err(refused)?;
                return Ok(TakenDemand::Here);
            }
        };
        // The run known before the request is the one that answers it, or one that ended since. Then
        // the demand is made once more, which changes nothing at a unit that has it already.
        let known = dispatcher.peer_run(&owner);
        dispatcher
            .retry::<PartitionKeyDemandRequest>(&owner)
            .until_answered(|| dispatcher.request(&owner, request.clone()))
            .await
            .change_context_lazy(|| PartitionClaimError::Request {
                entity: subject.entity.clone(),
                unit,
            })?
            .result
            .map_err(refused)?;
        let run = known.or_else(|| dispatcher.peer_run(&owner));
        Ok(TakenDemand::Remote { owner, run })
    }

    /// Resolves once the unit that took `demand` may have lost it with its node.
    async fn until_demand_is_lost(&self, demand: TakenDemand) {
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let (Some(dispatcher), TakenDemand::Remote { owner, run }) = (dispatcher, demand) else {
            return std::future::pending().await;
        };
        match run {
            Some(run) => dispatcher.peer_run_ended(&owner, run).await,
            // The node left membership after it answered, and its next run has no demand.
            None => dispatcher.target_returned(&owner).await,
        }
    }

    /// Hands the demand for a key to the unit the key belongs to, and answers at once. The holder
    /// waits for the key itself, so the request takes no place that the unit's claim could need. A
    /// unit that takes no part in the transition here yet, or no more, is not ready.
    pub(crate) fn answer_partition_key_demand(
        &self,
        request: PartitionKeyDemandRequest,
    ) -> Result<(), RemoteOperationFailure> {
        let PartitionKeyDemandRequest { subject, key } = request;
        let Some(key) = claimed_key(&subject, key)? else {
            let reason = "a demand names no branch key".to_string();
            return Err(RemoteOperationFailure::failed(subject.operation(), reason));
        };
        let unit = DomainNodeUnitRef::new(
            subject.entity.clone().in_domain(&subject.domain),
            subject.claimant,
        );
        // A unit that published its holdings in the epoch has its moves by the time it takes its
        // next command.
        if !self
            .inner
            .partition_holdings
            .takes_part(&unit, subject.epoch)
        {
            return Err(RemoteOperationFailure::not_ready(subject.operation()));
        }
        let demanded = DemandedKey {
            epoch: subject.epoch,
            key,
            holder: subject.holder,
        };
        // The demand waits for its place among the unit's commands on a task of its own, so that the
        // answer waits for none. A holder has one demand outstanding for each key whose input it
        // parks, which bounds them.
        if subject.entity.kind == ModelKind::Relay {
            let commands = self.materialized_unit_commands(&subject, subject.claimant)?;
            nervix_primitives::task::spawn(async move {
                commands
                    .send(RelayStateCommand::PartitionDemand(demanded))
                    .await
                    .means_shutdown("relay unit whose key another unit holds");
            });
        } else {
            let claimant = self.asked_processor(&subject, subject.claimant)?;
            nervix_primitives::task::spawn(async move {
                claimant
                    .hand(ProcessorNodeCommand::PartitionDemand(demanded))
                    .await;
            });
        }
        Ok(())
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
#[path = "partition_key_handover_tests.rs"]
mod tests;
