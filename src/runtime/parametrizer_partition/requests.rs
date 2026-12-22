//! One part of the scheduled parametrizer partition's branch ownership.
//!
//! Layer: data plane.
//!
//! - **Owns.** The partition owner's registry and published branch table.
//! - **Depends on.** Committed placement, persisted branch state and typed interconnect reports.
//! - **Must not know.** Plexus text, message payloads or another partition's registry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

impl Runtime {
    /// The owner that decides a place request of `source` for `key`, checked against the request
    /// each time its lock was taken for it.
    fn placing_owner<'owner>(
        &self,
        service: &ParametrizerPartitionService,
        owner: &'owner mut Option<ParametrizerPartition>,
        subject: &BranchPartitionSubject,
        key: &BranchKey,
        source: &ClusterNodeName,
    ) -> Result<&'owner mut ParametrizerPartition, RemoteOperationFailure> {
        let rejected = || RemoteOperationFailure::rejected(subject_failure(subject));
        if !self.serves_branch_partition(subject) {
            return Err(rejected());
        }
        let owner = owner.as_mut().ok_or_else(rejected)?;
        if &owner.subject != subject {
            return Err(rejected());
        }
        // This node may have prepared a newer epoch than the source still runs.
        // Validate against the requested service's layout, not the node's newest
        // execution, while the old service remains available.
        let belongs = service
            .partitioning
            .unit_of(&Some(key.clone()))
            .is_ok_and(|unit| unit == subject.unit);
        if !belongs {
            return Err(rejected());
        }
        if owner.table.is_draining(key) {
            return Err(RemoteOperationFailure::not_ready(subject_failure(subject)));
        }
        // An HTTP or reingestor entry point can run on a node without a scheduled graph unit.
        // Give that node the complete table once, then include it in later publications. Without
        // this enrollment, each new key on that node fetches the growing table again.
        if source != &service.scheduled_owner && !owner.peers.contains(source) {
            owner.peers.push(source.clone());
            owner.needs_resync = true;
            tracing::info!(
                ?source,
                ?subject,
                "enrolled branch entry point for owner publications"
            );
        }
        Ok(owner)
    }

    async fn answer_place_branch(
        &self,
        peer: &ClusterNodeName,
        request: BranchOwnershipRequest,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        let BranchOwnershipRequest::Place {
            subject,
            key,
            source,
            mode: _,
            accepted_at,
            ..
        } = request
        else {
            unreachable!("only a place request is dispatched to this handler")
        };
        if &source != peer {
            return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
        }
        let service = self
            .branch_partition_service(&subject)
            .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
        let key = BranchKey::from_remote_key(key)
            .ok()
            .flatten()
            .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
        let mut guard = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one partition owner lock serializes a new-key place request with expiry and reports",
            service.owner.lock().await,
        );
        let owner = self.placing_owner(&service, &mut guard, &subject, &key, &source)?;
        if !owner.placing_takes_turn(&key) {
            return self
                .place_and_publish(&service, owner, &subject, key, accepted_at)
                .await;
        }
        // The partition that has to answer a claim may be asking this one for another key, and that
        // answer takes the owner. So whoever has the turn leaves the owner free meanwhile.
        drop(guard);
        let turn = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "a new key waits for its partition's turn at most once per place request during the \
             current repartition epoch",
            service.claims.lock().await,
        );
        let former = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a new key makes at most one claim from its previous partition during the current \
             repartition epoch",
            self.claim_partition_key(&service, &turn, &key, Some(accepted_at)),
        )
        .await?;
        let mut guard = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one more partition owner lock per place request that took its partition's turn \
             during the current repartition epoch",
            service.owner.lock().await,
        );
        let owner = self.placing_owner(&service, &mut guard, &subject, &key, &source)?;
        let placed = self
            .place_and_publish(&service, owner, &subject, key.clone(), accepted_at)
            .await?;
        drop(guard);
        if let Some(former) = former {
            // The owner keeps its mark until the former partition confirms, so its maintenance
            // asks again.
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a claimed key is forgotten by its previous partition at most once per place \
                 request during the current repartition epoch",
                self.forget_claimed_partition_key(&service, &turn, &key, former),
            )
            .await
            .reported("have a claimed key's former partition forget it");
        }
        Ok(placed)
    }

    /// Decides the branch of `key` in its partition's `owner`, and answers once every running
    /// follower knows what that changed.
    async fn place_and_publish(
        &self,
        service: &ParametrizerPartitionService,
        owner: &mut ParametrizerPartition,
        subject: &BranchPartitionSubject,
        key: BranchKey,
        accepted_at: Timestamp,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        let _backup_publication = self.backup_publication(&subject.domain);
        let placed = owner.place(key, accepted_at);
        if let Some(publication) = &placed.publication {
            // The route waits for the owner decision and its publication. The registry's
            // complete lifecycle is checkpointed at the declared snapshot cadence and
            // again before backup, handoff and stop. Encoding it for every new key would
            // make a large below-limit intake quadratic in both bytes and work.
            for change in &publication.changes {
                let Some(key) = BranchKey::from_remote_key(change.key.clone())
                    .ok()
                    .flatten()
                else {
                    continue;
                };
                match change.kind {
                    BranchDecisionKind::Create => self.observe_owned_branch_created(
                        &subject.domain,
                        &subject.parametrizer,
                        &key,
                    ),
                    BranchDecisionKind::Remove => self.observe_owned_branch_removed(
                        &subject.domain,
                        &subject.parametrizer,
                        &key,
                        Some(BranchEvictionReason::Lru),
                    ),
                    BranchDecisionKind::Keep | BranchDecisionKind::Drain => {}
                }
            }
            service.publish(publication);
        }
        if owner.needs_resync {
            self.persist_partition_registry(owner).map_err(|error| {
                RemoteOperationFailure::failed(subject_failure(subject), format!("{error:#}"))
            })?;
            service.replace_from_owner(owner);
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "one missed publication makes this owner resynchronize its scheduled followers \
                 before it answers another place",
                self.send_partition_table_snapshot(owner),
            )
            .await?;
            owner.needs_resync = false;
        } else if let Some(publication) = &placed.publication
            && let Err(error) = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "each branch-table revision is sent once to this partition's scheduled followers \
                 after its placement decision",
                self.send_partition_publication(owner, publication.clone()),
            )
            .await
        {
            owner.needs_resync = true;
            return Err(error);
        }
        Ok(BranchOwnershipAnswer::Placed {
            incarnation: placed.incarnation,
            version: owner.table.version,
        })
    }

    async fn answer_activity_report(
        &self,
        request: BranchOwnershipRequest,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        let BranchOwnershipRequest::Report {
            subject,
            key,
            incarnation,
            source,
            accepted_at,
        } = request
        else {
            unreachable!("only an activity report is dispatched to this handler")
        };
        let service = self
            .branch_partition_service(&subject)
            .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
        let key = BranchKey::from_remote_key(key)
            .ok()
            .flatten()
            .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
        let mut owner = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one partition owner lock records the follower's accepted input against the current \
             incarnation",
            service.owner.lock().await,
        );
        if !self.serves_branch_partition(&subject) {
            return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
        }
        let owner = owner
            .as_mut()
            .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
        if owner.subject != subject {
            return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
        }
        let _backup_publication = self.backup_publication(&subject.domain);
        if source != BranchActivitySource::GeneratorOutput {
            let (reported, publication) = owner.report(&key, incarnation, accepted_at);
            if !reported {
                return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
            }
            if let Some(publication) = &publication {
                service.publish(publication);
            }
            if owner.needs_resync {
                self.persist_partition_registry(owner).map_err(|error| {
                    RemoteOperationFailure::failed(subject_failure(&subject), format!("{error:#}"))
                })?;
                service.replace_from_owner(owner);
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a missed branch-table revision makes the owner resynchronize its followers \
                     before it answers another activity report",
                    self.send_partition_table_snapshot(owner),
                )
                .await?;
                owner.needs_resync = false;
            } else if let Some(publication) = publication
                && let Err(error) = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the inherited key's new origin is sent to the partition followers",
                    self.send_partition_publication(owner, publication),
                )
                .await
            {
                owner.needs_resync = true;
                return Err(error);
            }
        }
        Ok(BranchOwnershipAnswer::Reported)
    }

    /// Answer an authenticated request. A remote follower installs exactly the owner's published
    /// transition, while only the scheduled owner may change a registry.
    pub(crate) async fn answer_branch_ownership(
        &self,
        peer: &ClusterNodeName,
        request: BranchOwnershipRequest,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        match request {
            place @ BranchOwnershipRequest::Place { .. } => {
                self.answer_place_branch(peer, place).await
            }
            BranchOwnershipRequest::Withdraw {
                subject, source, ..
            } => {
                if &source != peer {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                if !self.serves_branch_partition(&subject) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                // Place is answered immediately in this revision, so there is no owner-side
                // reservation to remove. The entry point cancels its held record itself.
                Ok(BranchOwnershipAnswer::Withdrawn)
            }
            report @ BranchOwnershipRequest::Report { .. } => {
                self.answer_activity_report(report).await
            }
            BranchOwnershipRequest::Progress {
                subject,
                key,
                incarnation: _,
                part: _,
                pending_work: _,
            } => {
                let service = self
                    .branch_partition_service(&subject)
                    .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
                if !self.serves_branch_partition(&subject)
                    || nervix_primitives::expect_lint!(
                        nervix::sync_acquisition,
                        "one short owner lock checks whether a progress report targets an \
                         installed partition",
                        service.owner.lock().await,
                    )
                    .is_none()
                    || BranchKey::from_remote_key(key).ok().flatten().is_none()
                {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                Ok(BranchOwnershipAnswer::Reported)
            }
            BranchOwnershipRequest::Publish(publication) => {
                let subject = &publication.subject;
                if self.branch_partition_owner(subject).as_ref().ok() != Some(peer) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(subject)));
                }
                let service = self
                    .branch_partition_service(subject)
                    .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(subject)))?;
                if service.view.load().owner.as_ref() != Some(peer) {
                    // Incremental changes cannot repair a table from a previous owner. The
                    // current owner will retry with a complete table instead.
                    return Err(RemoteOperationFailure::not_ready(subject_failure(subject)));
                }
                if !service.publish(&publication) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(subject)));
                }
                Ok(BranchOwnershipAnswer::Published {
                    version: publication.version,
                })
            }
            BranchOwnershipRequest::ReplaceTable { subject, version } => {
                if self.branch_partition_owner(&subject).as_ref().ok() != Some(peer) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                let service = self
                    .branch_partition_service(&subject)
                    .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
                if service.subject != subject {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                // The owner is waiting for this reply while it holds its placement lock. Query
                // pages read its immutable published view without taking that lock.
                let view = Box::pin(self.fetch_branch_partition_view(
                    &subject,
                    peer.clone(),
                    Some(version),
                ))
                .await
                .map_err(|error| {
                    RemoteOperationFailure::failed(
                        subject_failure(&subject),
                        format!("could not fetch the branch table: {error:#}"),
                    )
                })?;
                service.replace_view_after_handoff(view);
                Ok(BranchOwnershipAnswer::Published { version })
            }
        }
    }

    /// Page queries have their own reserved Commands stream. A follower can ask for a page while
    /// every shared command stream is holding a branch placement request open.
    pub(crate) fn answer_branch_table_page(
        &self,
        request: BranchTablePageRequest,
    ) -> BranchOwnershipResponse {
        BranchOwnershipResponse {
            result: self.answer_branch_table_query(
                &request.subject,
                request.version,
                request.offset,
            ),
        }
    }

    /// Read a page without taking the owner's placement lock. The owner may be waiting for this
    /// answer while it holds that lock to complete a follower's resynchronization.
    fn answer_branch_table_query(
        &self,
        subject: &BranchPartitionSubject,
        version: Option<u64>,
        offset: u64,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        let service = self
            .branch_partition_service(subject)
            .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(subject)))?;
        if !self.serves_branch_partition(subject) {
            return Err(RemoteOperationFailure::rejected(subject_failure(subject)));
        }
        let dispatcher = self
            .inner
            .remote_dispatcher
            .load_full()
            .ok_or_else(|| RemoteOperationFailure::unavailable(subject_failure(subject)))?;
        let view = service.view.load_full();
        if view.owner.as_ref() != Some(dispatcher.local_node_id())
            || version.is_some_and(|version| version != view.version)
        {
            return Err(RemoteOperationFailure::not_ready(subject_failure(subject)));
        }
        let start = usize::try_from(offset)
            .map_err(|_| RemoteOperationFailure::rejected(subject_failure(subject)))?;
        if start > view.branches.len() {
            return Err(RemoteOperationFailure::rejected(subject_failure(subject)));
        }
        let total = u64::try_from(view.branches.len())
            .map_err(|_| RemoteOperationFailure::rejected(subject_failure(subject)))?;
        // Derive the page budget from the configured command limit. The other half leaves room
        // for the enclosing interconnect response and its accounting. Encoded keys vary in
        // length, so measure the actual page and shrink it below.
        let limit = PoolClass::Commands.payload_limit(&dispatcher.executor) / 2;
        let max_entries = usize::try_from(limit).unwrap_or(usize::MAX)
            / std::mem::size_of::<BranchTableEntryWire>();
        let mut count = (view.branches.len() - start).min(max_entries.max(1));
        loop {
            let entries = view
                .branches
                .iter()
                .skip(start)
                .take(count)
                .map(|(key, entry)| BranchTableEntryWire {
                    key: BranchKey::to_remote_key(&Some(key.clone())),
                    incarnation: entry.incarnation,
                    draining: entry.draining,
                })
                .collect();
            let answer = BranchOwnershipAnswer::Table {
                version: view.version,
                total,
                entries,
            };
            let response = BranchOwnershipResponse {
                result: Ok(answer.clone()),
            };
            let size = rkyv::to_bytes::<rkyv::rancor::Error>(&response)
                .map_err(|error| {
                    RemoteOperationFailure::failed(
                        subject_failure(subject),
                        format!("could not encode a branch table page: {error}"),
                    )
                })?
                .len();
            if u64::try_from(size).is_ok_and(|size| size <= limit) {
                return Ok(answer);
            }
            if count <= 1 {
                return Err(RemoteOperationFailure::failed(
                    subject_failure(subject),
                    "one branch table entry exceeds the command payload limit",
                ));
            }
            count /= 2;
        }
    }
}
