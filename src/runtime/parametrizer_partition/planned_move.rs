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
use nervix_interconnect::RequestError;
use nervix_models::{CoordinationIdentity, NodeUnitRef};
use nervix_primitives::sync::MutexGuard;

use super::*;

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

    /// Whether the owner that `failure` kept from answering a question may still answer it: only
    /// the exchange with it failed, and it has not left the cluster. An owner that refused, or one
    /// this node no longer names, decides nothing for the question before a move ends or another
    /// owner takes over.
    pub(in crate::runtime) fn same_owner_may_answer(failure: &Report<Self>) -> bool {
        let Self::Request = failure.current_context() else {
            return false;
        };
        !matches!(
            failure.downcast_ref::<RequestError>(),
            Some(RequestError::TargetLeft { .. } | RequestError::ShuttingDown { .. })
        )
    }
}

/// How an asker stands to the move that kept the owner of a partition from deciding.
pub(in crate::runtime) enum PartitionMove {
    /// The asker did not watch the move when it asked. The move may have ended since, so the asker
    /// asks once more. It watches the move from now on, unless this node installed other partition
    /// services in the meantime: another owner may decide by then.
    Found(Option<PartitionMoveWait>),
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
    /// Every hold of a planned move that `node` releases, and every new run of it. A move that is
    /// given up changes nothing else.
    releases: watch::Receiver<u64>,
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
            biased;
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

    /// Why this partition could not take a key over from its previous partition. A holder that
    /// rests while a move takes it away answers for itself, so whoever asked waits for that move.
    pub(super) fn claim_failure(
        &self,
        error: &Report<PartitionClaimError>,
    ) -> RemoteOperationFailure {
        if let PartitionClaimError::Refused {
            failure:
                failure @ RemoteOperationFailure::NotReady {
                    subject: RemoteOperationSubject::MovingUnit { .. },
                },
            ..
        } = error.current_context()
        {
            return failure.clone();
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
    async fn installed_partition_owner<'service>(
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
        if service.freeze.is_copied() {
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
        let Some(owner) = self.installed_partition_owner(&service).await else {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        };
        if !service.freeze.mark_copied(coordination) {
            return Err(Report::new(BranchOwnershipError::MoveEnded));
        }
        self.checkpoint_partition_registry(&key, &owner)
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
        // The next question has to come after the resting node's answer, so that a move that keeps
        // the owner from deciding that one as well changes the answer when it ends.
        let followed = nervix_primitives::select! {
            biased;
            changed = installs.changed() => {
                changed.assured("the node that waits keeps the sender of its own installs");
                return Ok(PartitionMove::Found(None));
            }
            followed = self.follow_handoff_releases(&node) => followed,
        };
        let Some(releases) = followed else {
            return Err(refusal);
        };
        Ok(PartitionMove::Found(Some(PartitionMoveWait {
            node,
            installs,
            releases,
        })))
    }

    /// Asks for the branch of `key` at the entry point that holds the key's first record and its
    /// acknowledgement. The record waits here while a planned move keeps the key's partition from
    /// deciding.
    pub(in crate::runtime) async fn place_entrypoint_branch(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        accepted_at: Timestamp,
        request: u64,
    ) -> error_stack::Result<u64, BranchOwnershipError> {
        self.ask_partition_owner(|| {
            self.request_branch_place(domain, parametrizer, key, accepted_at, request)
        })
        .await
    }

    /// Reports input of a branch that the entry point knows, while it holds the records. They wait
    /// here while a planned move keeps the key's partition from recording them.
    pub(in crate::runtime) async fn report_entrypoint_branch_activity(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        incarnation: u64,
        accepted_at: Timestamp,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        self.ask_partition_owner(|| {
            self.report_branch_activity(
                domain,
                parametrizer,
                key,
                incarnation,
                BranchActivitySource::EntrypointInput,
                accepted_at,
            )
        })
        .await
    }

    /// Puts one question to the owner of a partition through `ask`, and again after each move that
    /// kept the owner from deciding. The asker holds what it asks for until then, and gets back a
    /// refusal that has another reason than a move.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller passes its own place or activity report, which \
                                   goes to the partition's owner again after each move")
    )]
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
                PartitionMove::Found(found) => watched = found,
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
