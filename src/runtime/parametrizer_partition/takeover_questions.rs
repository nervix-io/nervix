//! How a partition drops its copy of a branch that another partition took over, the question
//! whether that one has the branch, and how a state-change statement waits for a replacement owner
//! to recover branches released to its partition.
//!
//! Layer: data plane.
//!
//! - **Owns.** The step that drops a copy, and that it waits for an older one in a third partition;
//!   when a partition may take it before it is told to, so that a record of the key does not wait
//!   for another partition's replicas; the question whether a partition has a branch that was given
//!   to it, for the partition that gave it, for a third one with a record of the key, and for a
//!   state-change statement whose unit's partition replaced a lost owner; what a partition answers
//!   to that; and that it looks for a key it was given and lacks.
//! - **Depends on.** The partition's registry and table, which partition a key was given to, the
//!   question itself, partition claim catalogs, branch-table confirmations, and this node's captures
//!   of a domain.
//! - **Must not know.** What a replica confirmed, how a key is located, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::{HandoffRelease, KeyTakeover, MemberReturns, RetryEnd};

use super::*;
use crate::runtime::{
    RuntimeStatePlacement,
    handoff_releases::ReleaseWatch,
    partition_claims::{CatalogedKey, PartitionClaimError, ReadCatalog, revision_changed},
    state_replication::HeldBy,
};

/// The registry revision in which this partition no longer holds a claimed branch, and the owner
/// run that saved it. The request waits for its replicas after releasing the partition's lock.
pub(super) struct ForgottenPartition {
    placement: Option<RuntimeStatePlacement>,
    revision: u64,
    start: HolderStart,
}

/// Result of checking this node's confirmed views for any `Released` branch absent from `own` and
/// not kept by any other partition at the same incarnation.
enum OrphanScan {
    /// No peer holds an orphaned released branch absent from `own`.
    Clear {
        own: Arc<ParametrizerPartitionService>,
    },
    /// At least one peer holds a released branch absent from `own` and not kept elsewhere.
    Orphaned {
        own: Arc<ParametrizerPartitionService>,
        own_view: StdArc<BranchTableView>,
        peers: Vec<(Arc<ParametrizerPartitionService>, u64)>,
    },
    /// A partition service is missing or has not received its scheduled owner's table yet.
    Incomplete,
    /// At least one partition has left the transition.
    Over,
}

impl Runtime {
    /// Drops this partition's copy of the branch of `key`, which it gave to the partition
    /// `claimant`, once that one has the branch. A record of the key waits here meanwhile.
    ///
    /// The external partition an inherited key left can hold older records of it, and its reader
    /// hands out one record after another. Once the claimant stored the branch, this partition
    /// removes its local copy so the record can continue. It keeps the removal in its published
    /// holdings until its assigned replicas confirm it and the claimant's later forget settles.
    /// While either partition rests for a move, whoever has the record waits for that move to end.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an older record of a key this partition gave away has the copy dropped once"
        )
    )]
    pub(super) async fn give_key_up(
        &self,
        service: &ParametrizerPartitionService,
        claimant: Unit,
        key: &BranchKey,
    ) -> Result<(), RemoteOperationFailure> {
        self.confirm_key_takeover(service, service.subject.unit, claimant, key)
            .await?;
        match self.partition_owner_readiness(service).await {
            OwnerReadiness::Decides(mut owner) => {
                if owner.given_to(key) == Some(claimant) {
                    let forgotten = self.forget_moved_key(service, &mut owner, key).await?;
                    if forgotten.placement.is_some() {
                        // The older input may continue after the local save. Maintenance clears
                        // the published removal when this partition's replicas store it, even if
                        // the claimant has since stopped asking for a forget.
                        service.await_replicas(forgotten.revision);
                    } else if let Some(transition) = owner.transition.as_mut() {
                        // A transient runtime has no saved copy another node can promote.
                        transition.confirmed_forgets(forgotten.revision);
                    }
                }
                Ok(())
            }
            OwnerReadiness::Rests => Err(service.resting_refusal()),
            // The caller looks at the partition afresh, and finds what became of it.
            OwnerReadiness::NotOwner => Ok(()),
        }
    }

    /// Returns once the partition `claimant` has the branch of `key` that the partition `holder` gave
    /// it. Until then the partition of `service`, which has a record of the key, refuses it, and
    /// whoever has the record asks again.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a partition asks about a key given to another one only for a record of it"
        )
    )]
    pub(super) async fn confirm_key_takeover(
        &self,
        service: &ParametrizerPartitionService,
        holder: Unit,
        claimant: Unit,
        key: &BranchKey,
    ) -> Result<(), RemoteOperationFailure> {
        let question = PartitionClaimSubject {
            claimant,
            ..service.claim_from(holder)
        };
        let takeover = self
            .request_key_takeover(&question, key)
            .await
            .map_err(|error| service.claim_failure(&error))?;
        match takeover {
            KeyTakeover::Settled => Ok(()),
            KeyTakeover::Pending => Err(RemoteOperationFailure::not_ready(subject_failure(
                &service.subject,
            ))),
        }
    }

    /// Drops the branch of `key`, which another partition took over from `owner`, and returns once
    /// that is stored and every running follower knows it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a former partition forgets one moved branch key once per repartition epoch"
        )
    )]
    pub(super) async fn forget_moved_key(
        &self,
        service: &ParametrizerPartitionService,
        owner: &mut ParametrizerPartition,
        key: &BranchKey,
    ) -> Result<ForgottenPartition, RemoteOperationFailure> {
        let subject = &service.subject;
        if owner.table.is_released(key) && owner.owes_forget(key) {
            // This entry is all that remembers an older copy in a third partition. The owner's
            // maintenance has that one forgotten first.
            return Err(RemoteOperationFailure::not_ready(subject_failure(subject)));
        }
        // A cut that asked for its instant may have read the claimant's partition before the
        // claimant took the branch over, so it must still find the branch here.
        let _backup_publication = self.backup_publication_after_cuts(&subject.domain).await;
        // A branch that was given away counts in its new partition, and here no more.
        let counted = !owner.gave_away(key);
        let change = owner.forget(key);
        if counted && change.is_some() {
            self.observe_owned_branch_removed(&subject.domain, &subject.parametrizer, key, None);
        }
        if change.is_some() || !service.claim_steps_are_settled(owner, self) {
            self.settle_claim_step(service, owner, change.as_ref())
                .await?;
        }
        let placement = if self.inner.state_store.is_some() {
            let mut placement = self
                .partition_registry_placement(subject)
                .map_err(|_| RemoteOperationFailure::not_ready(subject_failure(subject)))?;
            placement.checkpoint_lineage = owner.checkpoint_lineage.clone();
            Some(placement)
        } else {
            None
        };
        let revision = owner.registry.version();
        if let Some(placement) = placement.as_ref() {
            self.announce_stored_checkpoint(placement, revision);
        }
        let Some(transition) = owner.transition.as_ref() else {
            return Err(RemoteOperationFailure::not_ready(subject_failure(subject)));
        };
        let start = transition.start();
        Ok(ForgottenPartition {
            placement,
            revision,
            start,
        })
    }

    /// Finish the forget only after each replica assigned to this partition stored the registry
    /// without the claimed key. The owner lock is free throughout that wait.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a holder checks the assigned replicas once per forgotten branch key during \
                      a repartition epoch"
        )
    )]
    pub(super) async fn confirm_parametrizer_forget(
        &self,
        service: &ParametrizerPartitionService,
        forgotten: ForgottenPartition,
    ) -> Result<(), RemoteOperationFailure> {
        let subject = subject_failure(&service.subject);
        let held = match forgotten.placement {
            Some(placement) => {
                self.wait_for_holder_replicas(subject.clone(), placement, forgotten.revision)
                    .await?
            }
            None => HeldBy::Nobody,
        };
        let mut installed = service.owner.lock().await;
        let Some(owner) = installed.as_mut() else {
            return Err(RemoteOperationFailure::not_ready(subject));
        };
        let Some(transition) = owner.transition.as_mut() else {
            // The partition already retired this transition while the replica wait ran. Its
            // claimant no longer needs a pending holding from this owner.
            return Ok(());
        };
        if transition.start() != forgotten.start || !self.is_still_held(&held) {
            return Err(RemoteOperationFailure::not_ready(subject));
        }
        transition.confirmed_forgets(forgotten.revision);
        Ok(())
    }

    /// Answers whether the partition that `subject` names as claimant has the branch of `key`, which
    /// the holder gave it. If it has, that is stored and every running follower knows it by then.
    ///
    /// While this node's capture holds the domain the answer is no: the holder's node may still have
    /// to capture the branch. A partition that lacks the key although nobody is claiming it looks
    /// for the key by itself: the claim that the key was given for ended before it was done.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "another partition asks about a key given to this one only for a record of it"
        )
    )]
    pub(in crate::runtime) async fn answer_key_takeover(
        &self,
        subject: &PartitionClaimSubject,
        key: &BranchKey,
    ) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
        let Some(partition) = subject.claiming_partition() else {
            return Err(RemoteOperationFailure::rejected(subject.operation()));
        };
        let not_ready = || RemoteOperationFailure::not_ready(subject_failure(&partition));
        let service = self
            .branch_partition_service(&partition)
            .map_err(|_| not_ready())?;
        let mut installed = match self.partition_owner_readiness(&service).await {
            OwnerReadiness::Decides(owner) => owner,
            OwnerReadiness::Rests => return Err(service.resting_refusal()),
            OwnerReadiness::NotOwner => return Err(not_ready()),
        };
        let owner = &mut *installed;
        if self.is_domain_held_for_capture(&partition.domain) {
            if !owner.registry.contains_key(key)
                && let Some(transition) = owner.transition.as_mut()
            {
                transition.request_inherited_catalog_pass();
            }
            return Ok(PartitionTransitionAnswer::Takeover(KeyTakeover::Pending));
        }
        // A step that ended early is settled first. The answer counts only what is settled, and a
        // maintenance pass, which this question may wake, begins only from there.
        if !service.claim_steps_are_settled(owner, self) {
            let _backup_publication = self.backup_publication(&partition.domain);
            self.settle_claim_step(&service, owner, None).await?;
        }
        if owner.registry.contains_key(key) {
            return Ok(PartitionTransitionAnswer::Takeover(KeyTakeover::Settled));
        }
        if let Some(transition) = owner.transition.as_mut() {
            transition.request_inherited_catalog_pass();
            service.takeovers.send_replace(());
        }
        Ok(PartitionTransitionAnswer::Takeover(KeyTakeover::Pending))
    }
}

/// Node-wide signals that can change which partition services exist or which owners are reachable
/// while a state-change statement waits for given-away branches to be recovered.
struct GivenBranchSignals {
    revisions: Option<watch::Receiver<u64>>,
    services: ReleaseWatch,
    member_returns: Option<MemberReturns>,
}

impl GivenBranchSignals {
    fn subscribe(runtime: &Runtime, domain: &DomainName) -> Self {
        Self {
            revisions: runtime.installed_revisions(domain),
            services: runtime
                .inner
                .handoff_releases
                .subscribe(HandoffRelease::ServicesChanged),
            member_returns: runtime
                .inner
                .remote_dispatcher
                .load_full()
                .map(|dispatcher| dispatcher.subscribe_member_returns()),
        }
    }
}

/// View watches for `own` and the peer partitions holding orphaned `Released` branches.
struct GivenBranchWatches {
    own_changes: watch::Receiver<u64>,
    own_creations: watch::Receiver<u64>,
    peer_changes: Vec<watch::Receiver<u64>>,
}

impl GivenBranchWatches {
    fn subscribe(
        own: &ParametrizerPartitionService,
        peers: &[(Arc<ParametrizerPartitionService>, u64)],
    ) -> Self {
        Self {
            own_changes: own.changes(),
            own_creations: own.creations(),
            peer_changes: peers.iter().map(|(peer, _)| peer.changes()).collect(),
        }
    }

    async fn wait_progress(&mut self, signals: &mut GivenBranchSignals) {
        nervix_primitives::select! {
            biased;
            _ = self.own_creations.changed() => {}
            _ = self.own_changes.changed() => {}
            () = any_view_changed(&mut self.peer_changes) => {}
            () = revision_changed(&mut signals.revisions) => {}
            _ = signals.services.changed() => {}
            () = any_member_returned(&mut signals.member_returns) => {}
        }
    }
}

/// Outcome of one reconciliation attempt for orphaned `Released` branches.
enum OrphanReconcile {
    /// No orphaned branch remains for `own`, and `own`'s table is confirmed.
    Confirmed,
    /// The transition retired while reconciling.
    Over,
    /// Re-scan views and continue reconciling.
    Continue { need_own_reconfirm: bool },
}

impl Runtime {
    /// Ensures that every branch released by another partition to `transition.unit` under an
    /// inherited partition count is listed in `transition.unit`'s confirmed view before a state
    /// change proceeds.
    ///
    /// When no peer view names an orphaned `Released` branch (one absent from `transition.unit`
    /// and not kept elsewhere at the same incarnation), this returns immediately with zero network
    /// requests. Otherwise it reads only the affected peers' claim catalogs for `transition.unit`,
    /// asks `transition.unit`'s owner to settle any missing keys, waits event-driven until they
    /// appear or the transition ends, and confirms `transition.unit`'s table once more.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a statement checks once per unit for branches released to its partition \
                      whose replacement owner has yet to take them over"
        )
    )]
    pub(in crate::runtime) async fn confirm_given_branches(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
    ) -> ChangeConfirmation {
        let own_unit = transition.unit;
        let mut need_own_reconfirm = false;

        loop {
            nervix_primitives::task::consume_budget().await;
            let mut signals = GivenBranchSignals::subscribe(self, domain);
            match self.scan_orphaned_released_branches(domain, transition) {
                OrphanScan::Over => return ChangeConfirmation::Over,
                OrphanScan::Incomplete => {
                    if self
                        .confirm_partition_tables(domain, transition, &transition.units())
                        .await
                        == ChangeConfirmation::Over
                    {
                        return ChangeConfirmation::Over;
                    }
                }
                OrphanScan::Clear { own } => {
                    if need_own_reconfirm {
                        let generation = own.generation;
                        if self
                            .confirm_partition_tables(
                                domain,
                                transition,
                                &BTreeSet::from([own_unit]),
                            )
                            .await
                            == ChangeConfirmation::Over
                        {
                            return ChangeConfirmation::Over;
                        }
                        need_own_reconfirm = false;
                        if self
                            .installed_service_of_epoch(&own.subject)
                            .is_none_or(|now| now.generation != generation)
                        {
                            continue;
                        }
                    }
                    own.confirmation.given_branches_checked();
                    return ChangeConfirmation::Confirmed;
                }
                OrphanScan::Orphaned {
                    own,
                    own_view,
                    peers,
                } => match self
                    .reconcile_orphaned_released_branches(
                        domain,
                        transition,
                        &own,
                        &own_view,
                        &peers,
                        &mut signals,
                    )
                    .await
                {
                    OrphanReconcile::Confirmed => return ChangeConfirmation::Confirmed,
                    OrphanReconcile::Over => return ChangeConfirmation::Over,
                    OrphanReconcile::Continue {
                        need_own_reconfirm: reconfirm,
                    } => need_own_reconfirm |= reconfirm,
                },
            }
        }
    }

    /// Reads the catalogs of `peers` that hold orphaned `Released` branches, asks `own`'s owner
    /// to take over any keys missing from `own_view`, and waits event-driven for progress.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "reads affected peer catalogs and wakes own takeover once per orphan scan \
                      pass during a state-change unit confirmation"
        )
    )]
    async fn reconcile_orphaned_released_branches(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        own: &Arc<ParametrizerPartitionService>,
        own_view: &BranchTableView,
        peers: &[(Arc<ParametrizerPartitionService>, u64)],
        signals: &mut GivenBranchSignals,
    ) -> OrphanReconcile {
        let own_unit = transition.unit;
        let parametrizer_entity = NodeRef::new(
            ModelKind::Parametrizer,
            ModelName::from(&transition.parametrizer),
        );
        let mut watches = GivenBranchWatches::subscribe(own, peers);
        // Re-check view versions after subscribing so no update between scan and subscribe is lost.
        if own.view.load().heard != own_view.heard
            || peers
                .iter()
                .any(|(peer, heard)| peer.view.load().heard != *heard)
        {
            return OrphanReconcile::Continue {
                need_own_reconfirm: false,
            };
        }
        let catalog = match self
            .read_orphaned_peer_catalogs(domain, &parametrizer_entity, transition, peers)
            .await
        {
            Ok(catalog) => catalog,
            Err((failed_peer, error)) => {
                if self.is_unconnected_peer_request(&error) {
                    let pair = BTreeSet::from([own_unit, failed_peer]);
                    return match self
                        .confirm_partition_tables(domain, transition, &pair)
                        .await
                    {
                        ChangeConfirmation::Over => OrphanReconcile::Over,
                        ChangeConfirmation::Confirmed => OrphanReconcile::Continue {
                            need_own_reconfirm: false,
                        },
                    };
                }
                self.wait_given_branch_retry(&error, &mut watches, signals)
                    .await;
                return OrphanReconcile::Continue {
                    need_own_reconfirm: false,
                };
            }
        };
        let missing: Vec<CatalogedKey> = catalog
            .into_keys()
            .into_iter()
            .filter(|cataloged| own_view.entry(&cataloged.key).is_none())
            .collect();
        if missing.is_empty() {
            let generation = own.generation;
            if self
                .confirm_partition_tables(domain, transition, &BTreeSet::from([own_unit]))
                .await
                == ChangeConfirmation::Over
            {
                return OrphanReconcile::Over;
            }
            if self
                .installed_service_of_epoch(&own.subject)
                .is_none_or(|now| now.generation != generation)
            {
                return OrphanReconcile::Continue {
                    need_own_reconfirm: false,
                };
            }
            own.confirmation.given_branches_checked();
            return OrphanReconcile::Confirmed;
        }
        match self
            .ask_own_takeover(domain, &parametrizer_entity, transition, &missing)
            .await
        {
            Ok(KeyTakeover::Settled) => {
                if self
                    .confirm_partition_tables(domain, transition, &BTreeSet::from([own_unit]))
                    .await
                    == ChangeConfirmation::Over
                {
                    return OrphanReconcile::Over;
                }
                OrphanReconcile::Continue {
                    need_own_reconfirm: true,
                }
            }
            Ok(KeyTakeover::Pending) => {
                watches.wait_progress(signals).await;
                OrphanReconcile::Continue {
                    need_own_reconfirm: true,
                }
            }
            Err(error) => {
                self.wait_given_branch_retry(&error, &mut watches, signals)
                    .await;
                OrphanReconcile::Continue {
                    need_own_reconfirm: false,
                }
            }
        }
    }

    /// Reads the claim catalogs for `transition.unit` from only the peers in `peers`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "reads catalogs from affected peers once per orphan reconciliation attempt"
        )
    )]
    async fn read_orphaned_peer_catalogs(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        transition: &UnitPartitionTransition,
        peers: &[(Arc<ParametrizerPartitionService>, u64)],
    ) -> Result<ReadCatalog, (Unit, Report<PartitionClaimError>)> {
        let mut catalog = ReadCatalog::default();
        for (peer, _) in peers {
            nervix_primitives::task::consume_budget().await;
            if let Err(error) = self
                .read_catalog_of(domain, entity, transition, peer.subject.unit, &mut catalog)
                .await
            {
                return Err((peer.subject.unit, error));
            }
        }
        Ok(catalog)
    }

    /// Asks `transition.unit`'s owner whether it has taken over each key in `missing`, returning
    /// `Pending` if any key has not settled yet.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "asks the claimant owner about each missing given-away key once per attempt"
        )
    )]
    async fn ask_own_takeover(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        transition: &UnitPartitionTransition,
        missing: &[CatalogedKey],
    ) -> error_stack::Result<KeyTakeover, PartitionClaimError> {
        let mut any_pending = false;
        for cataloged in missing {
            nervix_primitives::task::consume_budget().await;
            let subject = PartitionClaimSubject {
                domain: domain.clone(),
                entity: entity.clone(),
                epoch: transition.epoch,
                holder: cataloged.holder,
                claimant: transition.unit,
            };
            if self.request_key_takeover(&subject, &cataloged.key).await? == KeyTakeover::Pending {
                any_pending = true;
            }
        }
        Ok(if any_pending {
            KeyTakeover::Pending
        } else {
            KeyTakeover::Settled
        })
    }

    /// Scans the installed views of `transition` for any peer holding a `Released` branch that is
    /// absent from `transition.unit` and not kept by any other partition at the same incarnation.
    fn scan_orphaned_released_branches(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
    ) -> OrphanScan {
        let own_unit = transition.unit;
        let units = transition.units();
        let mut views = Vec::with_capacity(units.len());
        let mut own = None;
        for unit in units {
            let subject = transition.partition_of(domain, unit);
            let Some(service) = self.installed_service_of_epoch(&subject) else {
                return OrphanScan::Incomplete;
            };
            let view = service.view.load_full();
            if !view.takes_part_in_change() {
                return OrphanScan::Over;
            }
            if view.owner.as_ref() != Some(&service.scheduled_owner) {
                return OrphanScan::Incomplete;
            }
            if unit == own_unit {
                own = Some((service.clone(), view.clone()));
            }
            views.push((unit, service, view));
        }
        let Some((own_service, own_view)) = own else {
            return OrphanScan::Incomplete;
        };
        let mut peers = Vec::new();
        for (unit, service, view) in &views {
            if *unit == own_unit || !view.has_released() {
                continue;
            }
            if Self::peer_holds_orphaned_release(view, &own_view, &views) {
                peers.push((service.clone(), view.heard));
            }
        }
        if peers.is_empty() {
            OrphanScan::Clear { own: own_service }
        } else {
            OrphanScan::Orphaned {
                own: own_service,
                own_view,
                peers,
            }
        }
    }

    /// Whether `peer_view` holds a `Released` branch absent from `own_view` and not kept at the
    /// same incarnation in any partition's view of the transition.
    fn peer_holds_orphaned_release(
        peer_view: &BranchTableView,
        own_view: &BranchTableView,
        all_views: &[(
            Unit,
            Arc<ParametrizerPartitionService>,
            StdArc<BranchTableView>,
        )],
    ) -> bool {
        for (key, entry) in peer_view.decided() {
            if !entry.is_released() || own_view.entry(key).is_some() {
                continue;
            }
            let kept_elsewhere = all_views.iter().any(|(_, _, view)| {
                view.kept(key)
                    .is_some_and(|kept| kept.incarnation == entry.incarnation)
            });
            if !kept_elsewhere {
                return true;
            }
        }
        false
    }

    /// Whether `error` comes from asking a remote-mocked peer on a node without an interconnect.
    fn is_unconnected_peer_request(&self, error: &Report<PartitionClaimError>) -> bool {
        self.inner.remote_dispatcher.load().is_none()
            && matches!(error.current_context(), PartitionClaimError::Request { .. })
            && RetryEnd::of(error).is_none()
    }

    /// Waits after a failed catalog read or takeover question before re-scanning and retrying.
    async fn wait_given_branch_retry(
        &self,
        error: &Report<PartitionClaimError>,
        watches: &mut GivenBranchWatches,
        signals: &mut GivenBranchSignals,
    ) {
        if matches!(error.current_context(), PartitionClaimError::Request { .. })
            && matches!(RetryEnd::of(error), Some(RetryEnd::RunEnded))
        {
            return;
        }
        if matches!(error.current_context(), PartitionClaimError::Refused { .. }) {
            nervix_primitives::select! {
                biased;
                () = watches.wait_progress(signals) => {}
                () = self.until_table_is_read_again() => {}
            }
            return;
        }
        watches.wait_progress(signals).await;
    }
}

/// Resolves once any view receiver in `changes` reports an update or closes, or never when
/// `changes` is empty.
async fn any_view_changed(changes: &mut [watch::Receiver<u64>]) {
    if changes.is_empty() {
        std::future::pending::<()>().await;
    }
    let waits: Vec<_> = changes
        .iter_mut()
        .map(|receiver| Box::pin(receiver.changed()))
        .collect();
    let (changed, _, _) = futures_util::future::select_all(waits).await;
    match changed {
        Ok(()) | Err(_) => {}
    }
}

/// Resolves once cluster membership reports a returned peer, or never when unattached.
async fn any_member_returned(member_returns: &mut Option<MemberReturns>) {
    match member_returns {
        Some(returns) => returns.returned().await,
        None => std::future::pending::<()>().await,
    }
}

#[cfg(test)]
#[path = "takeover_questions_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "takeover_questions_shuttle_tests.rs"]
mod shuttle_tests;
