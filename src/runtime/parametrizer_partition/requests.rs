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

use error_stack::ResultExt as _;
use meticulous::OptionExt as _;

use super::*;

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
        let mut owner = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one partition owner lock serializes a new-key place request with expiry and reports",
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
        // This node may have prepared a newer epoch than the source still runs.
        // Validate against the requested service's layout, not the node's newest
        // execution, while the old service remains available.
        let belongs = service
            .partitioning
            .unit_of(&Some(key.clone()))
            .is_ok_and(|unit| unit == subject.unit);
        if !belongs {
            return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
        }
        if owner
            .table
            .branches
            .get(&key)
            .is_some_and(|entry| entry.draining)
        {
            return Err(RemoteOperationFailure::not_ready(subject_failure(&subject)));
        }
        let _backup_publication = self.backup_publication(&subject.domain);
        if !owner.registry.contains_key(&key) {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a new key makes at most one claim from its previous partition during the current \
                 repartition epoch",
                self.claim_partition_key(&service, owner, &key),
            )
            .await?;
        }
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
            BranchOwnershipRequest::ReplaceTable {
                subject,
                version,
                entries,
            } => {
                if self.branch_partition_owner(&subject).as_ref().ok() != Some(peer) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                let service = self
                    .branch_partition_service(&subject)
                    .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
                if service.subject != subject {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                let view = BranchTableView::replace_from_wire(peer.clone(), version, entries)
                    .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
                service.replace_view_after_handoff(view);
                Ok(BranchOwnershipAnswer::Published { version })
            }
            BranchOwnershipRequest::Query { subject } => {
                let service = self
                    .branch_partition_service(&subject)
                    .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
                let owner = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one short owner lock reads the complete table for a follower \
                     resynchronization request",
                    service.owner.lock().await,
                );
                if !self.serves_branch_partition(&subject) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                let owner = owner
                    .as_ref()
                    .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
                if owner.subject != subject {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                Ok(BranchOwnershipAnswer::Table {
                    version: owner.table.version,
                    entries: owner.entries_wire(),
                })
            }
        }
    }
}
