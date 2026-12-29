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

impl ParametrizerPartitionService {
    /// Checks a place request of `source` for `key` against the partition's `owner`, each time the
    /// owner is taken for it.
    fn admit_place(
        &self,
        owner: &mut ParametrizerPartition,
        key: &BranchKey,
        source: &ClusterNodeName,
    ) -> Result<(), RemoteOperationFailure> {
        let subject = &self.subject;
        // This node may have prepared a newer epoch than the source still runs.
        // Validate against the requested service's layout, not the node's newest
        // execution, while the old service remains available.
        let belongs = owner.limit.is_some()
            && self
                .partitioning
                .unit_of(&Some(key.clone()))
                .is_ok_and(|unit| unit == subject.unit);
        if !belongs {
            return Err(RemoteOperationFailure::rejected(subject_failure(subject)));
        }
        if owner.table.is_draining(key) {
            return Err(RemoteOperationFailure::not_ready(subject_failure(subject)));
        }
        // An HTTP or reingestor entry point can run on a node without a scheduled graph unit.
        // Give that node the complete table once, then include it in later publications. Without
        // this enrollment, each new key on that node fetches the growing table again.
        if source != &self.scheduled_owner && owner.followers.enroll(source) {
            tracing::info!(
                ?source,
                ?subject,
                "enrolled branch entry point for owner publications"
            );
        }
        Ok(())
    }
}

impl Runtime {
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
        // The source may still run the schedule of another key schema.
        let key = service
            .ordered(key)
            .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
        let mut owner = self.partition_owner_for_request(&service).await?;
        if let Some(claimant) = owner.given_to(key.key()) {
            // The other partition may be asking this one for a key at the same time, and that
            // answer takes the owner.
            drop(owner);
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a place request asks at most once about a key this partition gave away during \
                 the current repartition epoch",
                self.give_key_up(&service, claimant, key.key()),
            )
            .await?;
            owner = self.partition_owner_for_request(&service).await?;
        }
        service.admit_place(&mut owner, key.key(), &source)?;
        if !owner.placing_takes_turn(key.key()) {
            return self
                .place_and_publish(&service, &mut owner, &subject, key, accepted_at)
                .await;
        }
        // The partition that has to answer a claim may be asking this one for another key, and that
        // answer takes the owner. So whoever has the turn leaves the owner free meanwhile.
        drop(owner);
        let turn = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "a new key waits for its partition's turn at most once per place request during the \
             current repartition epoch",
            service.claims.lock().await,
        );
        let owed = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a new key makes at most one claim from its previous partition during the current \
             repartition epoch",
            self.claim_partition_key(&service, &turn, &key, Some(accepted_at)),
        )
        .await?;
        let mut owner = self.partition_owner_for_request(&service).await?;
        service.admit_place(&mut owner, key.key(), &source)?;
        let placed = self
            .place_and_publish(&service, &mut owner, &subject, key.clone(), accepted_at)
            .await?;
        drop(owner);
        if let Some(owed) = owed {
            // The owner keeps its mark until every former copy is gone, so its maintenance asks
            // again, or for the first time where the partition's replicas have yet to store the
            // key.
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a claimed key is forgotten by its previous partition at most once per place \
                 request during the current repartition epoch",
                self.forget_claimed_partition_key(&service, &turn, key.key(), &owed),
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
        key: OrderedBranchKey,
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
                    BranchDecisionKind::Keep
                    | BranchDecisionKind::Drain
                    | BranchDecisionKind::Record => {}
                }
            }
        }
        if placed.publication.is_some() || !service.table_is_current(owner, self) {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "each branch-table revision is sent once to this partition's followers after its \
                 placement decision, and a follower that missed one gets the complete table \
                 before the owner answers another place",
                service.publish_table(owner, placed.publication.as_ref(), self),
            )
            .await?;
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
        let mut installed = self
            .installed_partition_owner(&service)
            .await
            .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
        if service.freeze.is_copied() {
            return Err(service.resting_refusal());
        }
        let successor = if installed.has_successor {
            let Some(successor) = installed.successor.clone() else {
                return Err(service.resting_refusal());
            };
            Some(successor)
        } else {
            None
        };
        let owner = &mut *installed;
        let _backup_publication = self.backup_publication(&subject.domain);
        if source != BranchActivitySource::GeneratorOutput {
            let (reported, publication) = owner.report(&key, incarnation, accepted_at);
            if !reported {
                return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
            }
            if publication.is_some() || !service.table_is_current(owner, self) {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "an inherited key's new origin is sent once to this partition's followers, \
                     and a follower that missed a branch-table revision gets the complete table \
                     before the owner answers another activity report",
                    service.publish_table(owner, publication.as_ref(), self),
                )
                .await?;
            }
        }
        drop(installed);
        if let Some(successor) = successor
            && source != BranchActivitySource::GeneratorOutput
            && let Some(mut next_owner) = self.installed_partition_owner(&successor).await
        {
            let _ = next_owner.report(&key, incarnation, accepted_at);
        }
        Ok(BranchOwnershipAnswer::Reported)
    }

    /// Answer a request that changes what one lifetime records about WASM guest state: the
    /// generation a reset of the branch began, or the recovery attempt a refused lifetime spends or
    /// settles. A changed record is saved and published before the answer, so the answer is never
    /// ahead of what the partition's followers and its saved registry hold.
    async fn answer_wasm_record(
        &self,
        request: BranchOwnershipRequest,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        let (subject, key, incarnation) = match &request {
            BranchOwnershipRequest::BeginWasmGeneration {
                subject,
                key,
                incarnation,
                ..
            }
            | BranchOwnershipRequest::AdmitWasmRecovery {
                subject,
                key,
                incarnation,
                ..
            }
            | BranchOwnershipRequest::SettleWasmRecovery {
                subject,
                key,
                incarnation,
                ..
            } => (subject.clone(), key.clone(), *incarnation),
            _ => unreachable!("only a WASM record request is dispatched to this handler"),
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
            "one partition owner lock records one lifetime's WASM guest-state record",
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
        let (answer, publication) = match request {
            BranchOwnershipRequest::BeginWasmGeneration {
                processor,
                generation,
                ..
            } => {
                let changed = owner.change_wasm_record(&key, incarnation, |record| {
                    record.begin_generation(processor, generation)
                });
                // A reset of a lifetime that ended has nothing to begin: the branch's guest state
                // ended with it.
                let Some((_, publication)) = changed else {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                };
                (
                    BranchOwnershipAnswer::WasmRecorded {
                        version: owner.table.version,
                    },
                    publication,
                )
            }
            BranchOwnershipRequest::AdmitWasmRecovery {
                processor,
                generation,
                rejection,
                ..
            } => {
                let request =
                    WasmStateResetScope::Branch(key.fingerprint()).recovery_request(generation);
                let changed = owner.change_wasm_record(&key, incarnation, |record| {
                    // The branch already began a later lifetime of its own, so the refused one
                    // was replaced and there is nothing left to discard.
                    if record
                        .generation_of(&processor)
                        .is_some_and(|own| own > generation)
                    {
                        return WasmStateRecoveryAdmission::AlreadyRecovered;
                    }
                    record
                        .recovery_of(processor)
                        .admit(generation, rejection, request)
                });
                match changed {
                    Some((admission, publication)) => {
                        (BranchOwnershipAnswer::WasmRecovery(admission), publication)
                    }
                    // A lifetime that ended took its refused guest state with it.
                    None => (
                        BranchOwnershipAnswer::WasmRecovery(
                            WasmStateRecoveryAdmission::AlreadyRecovered,
                        ),
                        None,
                    ),
                }
            }
            BranchOwnershipRequest::SettleWasmRecovery {
                processor,
                request,
                outcome,
                ..
            } => {
                let changed = owner.change_wasm_record(&key, incarnation, |record| {
                    record.recovery_of(processor).settle(&request, outcome)
                });
                match changed {
                    Some((settled, publication)) => (
                        BranchOwnershipAnswer::WasmRecoverySettled { settled },
                        publication,
                    ),
                    None => (
                        BranchOwnershipAnswer::WasmRecoverySettled { settled: false },
                        None,
                    ),
                }
            }
            _ => unreachable!("only a WASM record request is dispatched to this handler"),
        };
        if let Some(publication) = publication {
            // The changed record is stored before any node learns of it, so no follower holds a
            // record its owner could lose.
            let saved = self.persist_partition_registry(owner).map_err(|error| {
                RemoteOperationFailure::failed(subject_failure(&subject), format!("{error:#}"))
            })?;
            // A later owner's registry stays stored, and with it this record is not: the requester
            // asks again, as a claim step does, once the later owner answers.
            if saved == RegistrySave::Superseded {
                return Err(RemoteOperationFailure::not_ready(subject_failure(&subject)));
            }
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a changed WASM guest-state record reaches this node's view and the partition's \
                 followers before the change is answered",
                service.publish_table(owner, Some(&publication), self),
            )
            .await?;
        }
        Ok(answer)
    }

    /// Answers `follower`, which holds `held` and asks whether that is still the owner's table of
    /// `subject`, once it holds the table the owner has now.
    async fn answer_table_question(
        &self,
        follower: &ClusterNodeName,
        subject: &BranchPartitionSubject,
        held: HeldBranchTable,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        let rejected = || RemoteOperationFailure::rejected(subject_failure(subject));
        let service = self
            .branch_partition_service(subject)
            .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(subject)))?;
        // The owner's own node reads the owner's decisions as they are made, and follows nobody.
        if follower == &service.scheduled_owner {
            return Err(rejected());
        }
        // The table stays as it is until the follower holds it. An owner that rests answers as
        // well, because it decides nothing here.
        let mut installed = self
            .installed_partition_owner(&service)
            .await
            .ok_or_else(rejected)?;
        let owner = &mut *installed;
        if !self.serves_branch_partition(subject) || &owner.subject != subject {
            return Err(rejected());
        }
        let _backup_publication = self.backup_publication(&subject.domain);
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a follower asks once for each time its node restored branches, and gets the complete \
             table only if it missed a branch-table revision",
            service.confirm_table(owner, follower, held, self),
        )
        .await?;
        Ok(BranchOwnershipAnswer::TableConfirmed)
    }

    /// Answer what an authenticated entry point or follower asks this partition's owner. Only the
    /// scheduled owner may change a registry.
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
            record @ (BranchOwnershipRequest::BeginWasmGeneration { .. }
            | BranchOwnershipRequest::AdmitWasmRecovery { .. }
            | BranchOwnershipRequest::SettleWasmRecovery { .. }) => {
                self.answer_wasm_record(record).await
            }
            BranchOwnershipRequest::ConfirmTable { subject, held } => {
                self.answer_table_question(peer, &subject, held).await
            }
        }
    }

    /// Page queries have their own reserved Commands stream. A follower can ask for a page while
    /// every shared command stream is holding a branch placement request open.
    pub(crate) fn answer_branch_table_page(
        &self,
        request: &BranchTablePageRequest,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        self.answer_branch_table_query(&request.subject, request.version, request.offset)
    }

    /// Read a page without taking the owner's placement lock. The owner may be waiting for this
    /// answer while it holds that lock to bring a follower the complete table.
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
        // The view also holds removed branches whose parts are still stopping on this node. A
        // page lists only the owner's decisions, which a version fixes; those entries can leave
        // without a new version, so they are skipped rather than counted.
        let decided = view.branches.len();
        if start > decided {
            return Err(RemoteOperationFailure::rejected(subject_failure(subject)));
        }
        let total = u64::try_from(decided)
            .map_err(|_| RemoteOperationFailure::rejected(subject_failure(subject)))?;
        // Derive the page budget from the configured command limit. The other half leaves room
        // for the enclosing interconnect response and its accounting. Bound the initial slice by
        // each key's byte length so large-key tables encode only one page instead of repeatedly
        // serializing the entire remaining table while halving.
        let limit = PoolClass::Commands.payload_limit(&dispatcher.executor) / 2;
        let max_entries = usize::try_from(limit).unwrap_or(usize::MAX)
            / std::mem::size_of::<BranchTableEntryWire>();
        let mut entries = view.wire_entries_within_budget(
            start,
            (decided - start).min(max_entries.max(1)),
            limit,
        );
        loop {
            let response = BranchOwnershipResponse {
                result: Ok(BranchOwnershipAnswer::Table {
                    version: view.version,
                    total,
                    entries,
                }),
            };
            let size = rkyv::to_bytes::<rkyv::rancor::Error>(&response)
                .map_err(|error| {
                    RemoteOperationFailure::failed(
                        subject_failure(subject),
                        format!("could not encode a branch table page: {error}"),
                    )
                })?
                .len();
            let Ok(answer) = response.result else {
                unreachable!("the response above was constructed with Ok(Table)");
            };
            if u64::try_from(size).is_ok_and(|size| size <= limit) {
                return Ok(answer);
            }
            let BranchOwnershipAnswer::Table {
                entries: mut kept, ..
            } = answer
            else {
                unreachable!("the response above was constructed with Table");
            };
            if kept.len() <= 1 {
                return Err(RemoteOperationFailure::failed(
                    subject_failure(subject),
                    "one branch table entry exceeds the command payload limit",
                ));
            }
            kept.truncate(kept.len() / 2);
            entries = kept;
        }
    }
}
