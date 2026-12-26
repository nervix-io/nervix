//! A partition's rest while a planned move takes it to another node.
//!
//! Layer: data plane.
//!
//! - **Owns.** The copy of a partition's registry that its next owner starts from, the owner's rest
//!   from that copy to the end of the move, and the wait of a question the resting owner could not
//!   decide.
//! - **Depends on.** The freeze the move's hold puts on the partition's unit, the partition
//!   services this node installed, and what the nodes count that can end such a wait.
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

use nervix_interconnect::{HandoffRelease, RetryEnd};
use nervix_models::{CoordinationIdentity, NodeUnitRef};
use nervix_primitives::sync::MutexGuard;

use super::{
    super::handoff_releases::{FollowedRelease, ReleaseWatch},
    *,
};

/// What a question about a partition meets at this node.
pub(super) enum OwnerReadiness<'service> {
    /// The owner decides. Until it is dropped nothing else is decided about the partition, and no
    /// move copies its registry.
    Decides(InstalledOwner<'service>),
    /// A move copied the registry and has not ended, so the owner rests.
    Rests,
    /// This node holds no owner of the partition, or replaced the one the question came for.
    NotOwner,
}

/// The owner of a partition, held under the lock of the service this node installed for it.
pub(super) struct InstalledOwner<'service> {
    owner: MutexGuard<'service, Option<ParametrizerPartition>>,
}

impl Deref for InstalledOwner<'_> {
    type Target = ParametrizerPartition;

    fn deref(&self) -> &ParametrizerPartition {
        self.owner
            .as_ref()
            .verified("only a service that has an owner hands it out")
    }
}

impl DerefMut for InstalledOwner<'_> {
    fn deref_mut(&mut self) -> &mut ParametrizerPartition {
        self.owner
            .as_mut()
            .verified("only a service that has an owner hands it out")
    }
}

impl BranchOwnershipError {
    /// What another node does that makes the question worth asking again, when it was refused
    /// because the owner of a partition rested. Any one of these is enough, and so is a change of
    /// the asker's own partition services. What can send the question past a node comes before
    /// what that node does itself.
    fn awaited_releases(&self) -> Option<Vec<FollowedRelease>> {
        let Self::Refused(RemoteOperationFailure::NotReady {
            subject: RemoteOperationSubject::MovingUnit { node, claimant, .. },
        }) = self
        else {
            return None;
        };
        // A move that is given up changes nothing but this, and only on the node that rests.
        let hold_ended = FollowedRelease::of(node, HandoffRelease::HoldEnded);
        let awaited = match claimant {
            // The question goes to the claimant again, which asks the resting owner's partition.
            // It asks the next owner once it knows that one, which the asker can know long before,
            // and nobody once it left the count change. The claimant has to reach the node that
            // rests as well, so it is asked about that one too. The asker itself need not reach it.
            Some(claimant) => vec![
                FollowedRelease::of(claimant, HandoffRelease::ServicesChanged),
                hold_ended.through(claimant),
            ],
            None => vec![hold_ended],
        };
        Some(awaited)
    }

    /// Whether the owner that `failure` kept from answering a question may still answer it: only
    /// the exchange with it failed, and it has not left the cluster. An owner that refused, or one
    /// this node no longer names, decides nothing for the question before a move ends or another
    /// owner takes over.
    pub(in crate::runtime) fn same_owner_may_answer(failure: &Report<Self>) -> bool {
        let Self::Request = failure.current_context() else {
            return false;
        };
        !matches!(
            RetryEnd::after(failure),
            Some(RetryEnd::MemberLeft | RetryEnd::TransportStopped)
        )
    }
}

/// How an asker stands to the move that kept the owner of a partition from deciding.
pub(in crate::runtime) enum PartitionMove {
    /// The asker did not watch everything that can end the move when it asked, and just began to
    /// watch one thing more. That may have happened before, so the asker asks once more. It goes
    /// on with this watch, or with a new one when something it watched happened meanwhile.
    Found(Option<PartitionMoveWait>),
    /// The asker watched everything that can end the move when it asked, so it waits before it
    /// asks again.
    Underway(PartitionMoveWait),
}

/// One asker's watch of the move that kept the owner of a partition from deciding. Each part of it
/// changes once the question is worth asking again.
pub(in crate::runtime) struct PartitionMoveWait {
    /// What the asker waits for on other nodes, as the refusal named them.
    awaited: Vec<FollowedRelease>,
    /// Counts the changes of this node's own partition services. A node changes the service of a
    /// partition before it changes anything else for a committed move, whatever then keeps the
    /// rest waiting, here or on the node the partition leaves.
    own_services: ReleaseWatch,
    /// Follow `awaited` in its order, as far as the asker got.
    followed: Vec<ReleaseWatch>,
}

impl PartitionMoveWait {
    /// Resolves once any of what the asker watches happened, or can no longer be followed, as when
    /// its node left. The next question then finds out where it stands.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a question waits here only when it meets a partition that is moving"
        )
    )]
    pub(in crate::runtime) async fn ended(&mut self) {
        let mut ends = vec![Box::pin(self.own_services.changed())];
        for followed in &mut self.followed {
            ends.push(Box::pin(followed.changed()));
        }
        futures_util::future::select_all(ends).await;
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

    /// Why this partition got no answer from the other one of a key's two: from its previous
    /// partition when it was to take the key over, or from the partition it gave the key to when a
    /// record needs the key here. When that one rests while a move takes it away, whoever asked
    /// waits for the move. The answer names this node as well, because the next question comes here
    /// again, and this node can learn of the partition's next owner before or after the one that
    /// asks.
    pub(super) fn claim_failure(
        &self,
        error: &Report<PartitionClaimError>,
    ) -> RemoteOperationFailure {
        if let PartitionClaimError::Refused {
            failure:
                RemoteOperationFailure::NotReady {
                    subject:
                        RemoteOperationSubject::MovingUnit {
                            domain, unit, node, ..
                        },
                },
            ..
        } = error.current_context()
        {
            return RemoteOperationFailure::not_ready(RemoteOperationSubject::MovingUnit {
                domain: domain.clone(),
                unit: unit.clone(),
                node: node.clone(),
                claimant: Some(self.scheduled_owner.clone()),
            });
        }
        RemoteOperationFailure::failed(subject_failure(&self.subject), format!("{error:#}"))
    }
}

impl Runtime {
    /// Waits for the decisions and the copy that came first, then returns the owner `service` has,
    /// unless this node put another service in its place meanwhile. Nobody would ask for what a
    /// replaced owner decides, and it does not know what the one in its place decided.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "every place, activity report, claim and maintenance pass locks the one \
                      owner of its partition"
        )
    )]
    pub(super) async fn installed_partition_owner<'service>(
        &self,
        service: &'service ParametrizerPartitionService,
    ) -> Option<InstalledOwner<'service>> {
        let owner = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one partition owner lock puts every decision about its branches and the copy for a \
             move in one order",
            service.owner.lock().await,
        );
        let installed = self
            .branch_partition_service(&service.subject)
            .is_ok_and(|installed| std::ptr::eq(&*installed, service));
        if owner.is_none() || !installed {
            return None;
        }
        Some(InstalledOwner { owner })
    }

    /// What a question that came through `service` meets once the decisions and the copy that came
    /// first are done.
    pub(super) async fn partition_owner_readiness<'service>(
        &self,
        service: &'service ParametrizerPartitionService,
    ) -> OwnerReadiness<'service> {
        let Some(owner) = self.installed_partition_owner(service).await else {
            return OwnerReadiness::NotOwner;
        };
        if service.freeze.is_copied() || owner.has_successor {
            return OwnerReadiness::Rests;
        }
        OwnerReadiness::Decides(owner)
    }

    /// The owner that answers a place or a report that came through `service`, or why this node
    /// refuses it.
    pub(super) async fn partition_owner_for_request<'service>(
        &self,
        service: &'service ParametrizerPartitionService,
    ) -> Result<InstalledOwner<'service>, RemoteOperationFailure> {
        match self.partition_owner_readiness(service).await {
            OwnerReadiness::Decides(owner) => Ok(owner),
            OwnerReadiness::Rests => Err(service.resting_refusal()),
            OwnerReadiness::NotOwner => Err(RemoteOperationFailure::rejected(subject_failure(
                &service.subject,
            ))),
        }
    }

    /// Copies the registry of the partition `unit` for the move `coordination`. The copy names every
    /// decision made before it, one in progress and the claim of a key included, and the owner makes
    /// none after it until the move ends.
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
        let _claiming = service.claims.lock().await;
        let Some(owner) = self.installed_partition_owner(&service).await else {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        };
        if !service.freeze.mark_copied(coordination) {
            return Err(Report::new(BranchOwnershipError::MoveEnded));
        }
        owner.registry_checkpoint()
    }

    /// Says how an asker stands to the move that kept the owner of a partition from deciding, or
    /// hands back a refusal that has another reason or cannot be waited out. `watched` is what the
    /// asker watched of the move when it asked, if anything.
    ///
    /// The asker begins to watch one thing after another and asks again after each, because that
    /// can have happened before. To watch another node it needs that node's first answer, which
    /// takes as long as the node cannot be reached. It waits for that answer only after a question
    /// that was refused although everything before was watched. So the next question needs the same
    /// node, and whatever sends the question elsewhere ends the wait.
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
        let Some(awaited) = refusal.current_context().awaited_releases() else {
            return Err(refusal);
        };
        let mut wait = match watched {
            Some(watched) if watched.awaited == awaited => watched,
            Some(_) | None => {
                tracing::debug!(
                    error = %format_args!("{refusal:#}"),
                    "a question about a branch waits for a planned move"
                );
                let own_services = self
                    .inner
                    .handoff_releases
                    .subscribe(HandoffRelease::ServicesChanged);
                return Ok(PartitionMove::Found(Some(PartitionMoveWait {
                    awaited,
                    own_services,
                    followed: Vec::new(),
                })));
            }
        };
        let Some(next) = wait.awaited.get(wait.followed.len()).cloned() else {
            return Ok(PartitionMove::Underway(wait));
        };
        let end = nervix_primitives::select! {
            biased;
            () = wait.ended() => return Ok(PartitionMove::Found(None)),
            end = self.follow_handoff_releases(next) => end,
        };
        let Some(end) = end else {
            return Err(refusal);
        };
        wait.followed.push(end);
        Ok(PartitionMove::Found(Some(wait)))
    }

    /// Puts one question to the owner of a partition through `ask`, and again after each move that
    /// kept the owner from deciding. The asker holds what it asks for until then, and gets back a
    /// refusal that has another reason than a move.
    ///
    /// Once `leaving` resolves the asker waits for no move any more, because the operation that
    /// ends it can be what keeps the move from ending on this node. The move may just have ended
    /// all the same, so it asks once more, and then takes whatever refusal it gets.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller passes its own place or activity report, which \
                                   goes to the partition's owner again after each move")
    )]
    pub(in crate::runtime) async fn ask_partition_owner<Answer, Asking>(
        &self,
        ask: impl Fn() -> Asking,
        leaving: impl Future<Output = ()>,
    ) -> error_stack::Result<Answer, BranchOwnershipError>
    where
        Asking: Future<Output = error_stack::Result<Answer, BranchOwnershipError>>,
    {
        let mut leaving = std::pin::pin!(leaving);
        let mut leaves = false;
        let mut watched = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let refusal = match ask().await {
                Ok(answer) => return Ok(answer),
                Err(refusal) => refusal,
            };
            if leaves {
                return Err(refusal);
            }
            nervix_primitives::select! {
                biased;
                asks_again = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a question waits only when it meets a partition that is moving",
                    self.until_worth_asking_again(&mut watched, refusal)
                ) => asks_again?,
                () = &mut leaving => leaves = true,
            }
        }
    }

    /// Returns once a question that came back with `refusal` is worth asking again, or hands back a
    /// refusal that has another reason than a move. `watched` is what the asker watched of the move
    /// when it asked, and then what it watches while it asks again.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a question comes here only when it meets a partition that is moving"
        )
    )]
    async fn until_worth_asking_again(
        &self,
        watched: &mut Option<PartitionMoveWait>,
        refusal: Report<BranchOwnershipError>,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        match self.partition_move(watched.take(), refusal).await? {
            PartitionMove::Found(found) => *watched = found,
            PartitionMove::Underway(mut underway) => underway.ended().await,
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "planned_move_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "planned_move_shuttle_tests.rs"]
mod shuttle_tests;
