//! A partition's rest while a planned move takes it to another node.
//!
//! Layer: data plane.
//!
//! - **Owns.** The copy of a partition's registry that its next owner starts from, the owner's rest
//!   from that copy to the end of the move, and the wait of a question the resting owner could not
//!   decide.
//! - **Depends on.** The freeze the move's hold puts on the partition's unit, and the partition
//!   services this node installed.
//! - **Must not know.** Why the partition moves, how the leader of the move drives its steps, or
//!   what the question carries.
//!
//! The next owner knows only what the copy names. So from the copy on the owner decides nothing: it
//! places, claims, releases, forgets, expires and evicts no branch and records no activity. It
//! refuses every question with the unit that moves, and whoever asked keeps its input and asks
//! again once the move ends. A committed move installs the partition's next service on every node,
//! which sends the question to the next owner. A move that is given up lifts its freeze, and the
//! same owner goes on from exactly what it had when the copy was taken.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::ops::{Deref, DerefMut};

use meticulous::ResultExt as _;
use nervix_models::{CoordinationIdentity, NodeUnitRef};
use nervix_primitives::sync::MutexGuard;

use super::*;

/// What a question about a partition meets at this node.
pub(super) enum OwnerTurn<'service> {
    /// The owner decides. Until the turn is dropped nothing else is decided about the partition,
    /// and no move copies its registry.
    Decides(DecidingOwner<'service>),
    /// A move copied the registry and has not ended, so the owner rests.
    Rests,
    /// This node holds no owner of the partition, or replaced the one the question came for.
    NotOwner,
}

/// A partition's owner for as long as it decides.
pub(super) struct DecidingOwner<'service> {
    owner: MutexGuard<'service, Option<ParametrizerPartition>>,
}

impl Deref for DecidingOwner<'_> {
    type Target = ParametrizerPartition;

    fn deref(&self) -> &ParametrizerPartition {
        self.owner
            .as_ref()
            .verified("a turn to decide begins only with an owner present")
    }
}

impl DerefMut for DecidingOwner<'_> {
    fn deref_mut(&mut self) -> &mut ParametrizerPartition {
        self.owner
            .as_mut()
            .verified("a turn to decide begins only with an owner present")
    }
}

impl BranchOwnershipError {
    /// The node whose owner of a partition rested, when that is why it refused.
    fn resting_node(&self) -> Option<&ClusterNodeName> {
        if let Self::Refused(RemoteOperationFailure::NotReady {
            subject: RemoteOperationSubject::MovingUnit { node, .. },
        }) = self
        {
            return Some(node);
        }
        None
    }
}

/// How an asker stands to the move that kept the owner of a partition from deciding.
pub(in crate::runtime) enum PartitionMove {
    /// The asker watches the move only from now on. The move may have ended before that, so the
    /// asker asks once more.
    Found(PartitionMoveWait),
    /// The asker watched the move already when it asked, so it waits before it asks again.
    Underway(PartitionMoveWait),
}

/// One asker's watch of the move that kept the owner of a partition from deciding.
pub(in crate::runtime) struct PartitionMoveWait {
    /// The node whose owner rests.
    node: ClusterNodeName,
    /// Every change of the partition services on this node. A committed move changes the service of
    /// the partition here before anything else of its revision, whatever keeps the rest of that
    /// revision waiting on this node or on the one the partition leaves.
    installs: watch::Receiver<u64>,
    /// Every hold of a planned move that `node` releases. A move that is given up changes nothing
    /// else.
    releases: watch::Receiver<Option<u64>>,
}

impl PartitionMoveWait {
    /// Resolves once this node installed other partition services, or the node whose owner rests
    /// released the hold of a move, whichever is first. The question is then worth asking again.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a question waits here only when it meets a partition that is moving"
        )
    )]
    pub(in crate::runtime) async fn ended(&mut self) {
        nervix_primitives::select! {
            changed = self.installs.changed() => {
                changed.assured("the node that waits keeps the sender of its own installs");
            }
            released = self.releases.changed() => {
                if let Err(closed) = released {
                    // The next question finds out what became of the node.
                    tracing::debug!(
                        node = %self.node,
                        %closed,
                        "a node that rested for a planned move can no longer be followed"
                    );
                }
            }
        }
    }
}

impl ParametrizerPartitionService {
    /// Why this node refuses a question while the owner of its partition rests.
    pub(super) fn resting_refusal(&self) -> RemoteOperationFailure {
        RemoteOperationFailure::not_ready(RemoteOperationSubject::moving_unit(
            &self.subject.domain,
            NodeUnitRef::new(
                NodeRef::new(
                    ModelKind::Parametrizer,
                    ModelName::from(&self.subject.parametrizer),
                ),
                self.subject.unit,
            ),
            &self.scheduled_owner,
        ))
    }
}

impl Runtime {
    /// Waits for the decisions and the copy that came first, then says what a question that came
    /// through `service` meets.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "every place, activity report, claim and maintenance pass takes its turn at \
                      the one owner of its partition"
        )
    )]
    pub(super) async fn partition_owner_turn<'service>(
        &self,
        service: &'service Arc<ParametrizerPartitionService>,
    ) -> OwnerTurn<'service> {
        let owner = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one partition owner lock puts every decision about its branches and the copy for a \
             move in one order",
            service.owner.lock().await,
        );
        // While the question waited, a schedule may have given the partition to another owner. What
        // the one it came for decided now, nobody would ask for again.
        let installed = self
            .branch_partition_service(&service.subject)
            .is_ok_and(|installed| Arc::ptr_eq(&installed, service));
        if owner.is_none() || !installed {
            return OwnerTurn::NotOwner;
        }
        if service.freeze.is_copied() {
            return OwnerTurn::Rests;
        }
        OwnerTurn::Decides(DecidingOwner { owner })
    }

    /// The owner's turn to answer a place or a report that came through `service`, or why this node
    /// refuses it.
    pub(super) async fn partition_owner_for_request<'service>(
        &self,
        service: &'service Arc<ParametrizerPartitionService>,
    ) -> Result<DecidingOwner<'service>, RemoteOperationFailure> {
        match self.partition_owner_turn(service).await {
            OwnerTurn::Decides(owner) => Ok(owner),
            OwnerTurn::Rests => Err(service.resting_refusal()),
            OwnerTurn::NotOwner => Err(RemoteOperationFailure::rejected(subject_failure(
                &service.subject,
            ))),
        }
    }

    /// Copies the registry of the partition `unit` for the move `coordination`. The copy names every
    /// decision made before it, one in progress included, and the owner makes none after it until
    /// the move ends.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a planned move copies the registry of each partition it takes"
        )
    )]
    pub(in crate::runtime) async fn copy_parametrizer_partition_for_move(
        &self,
        coordination: &CoordinationIdentity,
        domain: &DomainName,
        entity: &NodeRef,
        unit: Unit,
    ) -> error_stack::Result<PersistedRuntimeStateEntry, BranchOwnershipError> {
        let key = DomainNodeUnitRef::new(entity.in_domain(domain), unit);
        let service = match self.inner.parametrizer_partitions.get(&key) {
            Some(service) => service.value().clone(),
            None => return Err(Report::new(BranchOwnershipError::Unavailable)),
        };
        let owner = service.owner.lock().await;
        let Some(owner) = owner.as_ref() else {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        };
        if !service.freeze.mark_copied(coordination) {
            return Err(Report::new(BranchOwnershipError::MoveEnded));
        }
        self.checkpoint_partition_registry(&key, owner)
    }

    /// Says how an asker stands to the move that kept the owner of a partition from deciding, or
    /// hands back a refusal that has another reason or cannot be waited out. `watched` is the move
    /// the asker watched when it asked, if any.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a question comes here only when it meets a partition that is moving"
        )
    )]
    pub(in crate::runtime) async fn partition_move(
        &self,
        watched: Option<PartitionMoveWait>,
        refusal: Report<BranchOwnershipError>,
    ) -> error_stack::Result<PartitionMove, BranchOwnershipError> {
        let Some(node) = refusal.current_context().resting_node().cloned() else {
            return Err(refusal);
        };
        if let Some(watched) = watched
            && watched.node == node
        {
            return Ok(PartitionMove::Underway(watched));
        }
        tracing::debug!(
            error = %format_args!("{refusal:#}"),
            "a question about a branch waits for a planned move"
        );
        let mut installs = self.inner.parametrizer_partition_installs.subscribe();
        let mut releases = self.follow_handoff_releases(&node);
        // The next question has to follow a look at the count, so that a move that keeps the owner
        // from answering that one as well changes the count when it ends. Services installed here
        // meanwhile may give the partition an owner that does not rest.
        nervix_primitives::select! {
            changed = installs.changed() => {
                changed.assured("the node that waits keeps the sender of its own installs");
            }
            counted = releases.wait_for(Option::is_some) => {
                if counted.is_err() {
                    return Err(refusal);
                }
            }
        }
        Ok(PartitionMove::Found(PartitionMoveWait {
            node,
            installs,
            releases,
        }))
    }

    /// Puts one question to the owner of a partition through `ask`, and again after each move that
    /// kept the owner from deciding. The asker holds what it asks for until then, and gets back a
    /// refusal that has another reason than a move.
    pub(super) async fn ask_partition_owner<Answer, Asking>(
        &self,
        ask: impl Fn() -> Asking,
    ) -> error_stack::Result<Answer, BranchOwnershipError>
    where
        Asking: Future<Output = error_stack::Result<Answer, BranchOwnershipError>>,
    {
        let mut watched = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let refusal = match ask().await {
                Ok(answer) => return Ok(answer),
                Err(refusal) => refusal,
            };
            let partition_move = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a question asks about a move only when it meets a partition that is moving",
                self.partition_move(watched.take(), refusal)
            )
            .await?;
            match partition_move {
                PartitionMove::Found(found) => watched = Some(found),
                PartitionMove::Underway(mut underway) => {
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a question waits only when it meets a partition that is moving",
                        underway.ended()
                    )
                    .await;
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "planned_move_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "planned_move_shuttle_tests.rs"]
mod shuttle_tests;
