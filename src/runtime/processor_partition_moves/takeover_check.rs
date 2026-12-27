//! Event-driven takeover checks for restored misplaced branches on a moved holding unit.
//!
//! When a holding unit starts on a new server from a captured lifecycle while a partition
//! transition is open, any misplaced branch whose processor starts results in time may already
//! have been released by the former server after capture, while the claimant's forget is still
//! delayed. Those restored branches start resting until their claimant unit confirms it does not
//! hold or claim the key.
//!
//! Layer: data plane.
//! - **Owns.** Tracking which claimant units have an in-flight takeover check, grouping resting
//!   misplaced branches by claimant unit, running each check through `until_partition_step` with
//!   no timer, and applying the claimant's answer (marking taken branches quiet until forgotten,
//!   or waking confirmed-unclaimed branches once their partition list still names them).
//! - **Depends on.** The unit's branch registry, `UnitBranchLists`, `UnitPartitionTransition`,
//!   `PartitionTransitionRequest::ClaimStatus`, and `until_partition_step`.
//! - **Must not know.** Plexus text, transaction planning, consensus, or checkpoint storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a moved holding unit checks its restored misplaced branches once per claimant \
                  until each settles as taken or absent"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_interconnect::{PartitionClaimSubject, PartitionKeyTakeover, RemoteOperationFailure};
use nervix_models::{BranchKeyFingerprint, DomainName, NodeRef, Unit};
use nervix_primitives::sync::{CancellationToken, mpsc};
use nervix_recovery::NoReceiver as _;
use tracing::warn;

use super::{
    BranchKey, BranchTemplate, ClaimProgress, ProcessorBranches, ProcessorNodeCommand, Runtime,
    UnitPartitionTransition,
};
use crate::runtime::{
    branch_listing::{ListedLifetime, UnitBranchLists},
    partition_claims::{KeyPartitionTarget, PartitionClaimError},
};

/// Tracks in-flight takeover checks per claimant unit (never per branch key).
#[derive(Default)]
pub(super) struct RestedTakeoverChecks {
    in_flight: BTreeSet<Unit>,
}

/// What a holding unit needs from a claimant for one batch of resting misplaced branches.
pub(super) struct TakeoverCheckContext<'a> {
    pub(super) runtime: &'a Runtime,
    pub(super) domain: &'a DomainName,
    pub(super) template: &'a BranchTemplate,
    pub(super) transition: &'a UnitPartitionTransition,
    pub(super) entity: &'a NodeRef,
    pub(super) commands: &'a mpsc::Sender<ProcessorNodeCommand>,
    pub(super) ended: &'a CancellationToken,
}

impl RestedTakeoverChecks {
    /// Checks every resting misplaced branch in `instances` that still awaits a claimant check.
    ///
    /// Called once `confirmation.every_list_decides()` is true so `lists` can confirm each branch
    /// is still named by a partition table. For inherited partitions, a branch named only by this
    /// unit's own partition wakes immediately without a network round trip. For all other resting
    /// branches, fingerprints are grouped by target claimant unit and at most one event-driven
    /// check task runs per claimant unit at a time.
    pub(super) fn check_resting_misplaced(
        &mut self,
        context: &TakeoverCheckContext<'_>,
        instances: &ProcessorBranches,
        lists: &UnitBranchLists<'_>,
    ) {
        let Some(parametrizer) = context.template.parametrizer.as_ref() else {
            return;
        };
        let mut by_claimant: BTreeMap<Unit, Vec<BranchKeyFingerprint>> = BTreeMap::new();
        for (key, slot) in instances.branches() {
            let Some(task) = slot.live() else {
                continue;
            };
            if !task.needs_claim_rest_check() {
                continue;
            }
            let Some(branch_key) = key else {
                task.wake_claim_rest();
                continue;
            };
            let incarnation = instances
                .incarnation_of(key)
                .verified("the registry holds the key it just listed");
            if lists.find(key, incarnation) != ListedLifetime::Named {
                continue;
            }
            match resolve_claimant_target(
                context.runtime,
                context.domain,
                parametrizer,
                context.transition,
                branch_key,
                incarnation,
            ) {
                ClaimantTarget::WakeNow => task.wake_claim_rest(),
                ClaimantTarget::WaitForViews => {}
                ClaimantTarget::Ask(claimant) => {
                    by_claimant
                        .entry(claimant)
                        .or_default()
                        .push(branch_key.fingerprint());
                }
            }
        }
        for (claimant, fingerprints) in by_claimant {
            self.spawn_if_idle(context, claimant, fingerprints);
        }
    }

    /// Applies one claimant's answer to `instances` and, if any checked key was still `Claiming`,
    /// starts the next event-driven check for that claimant.
    pub(super) fn apply_checked(
        &mut self,
        context: &TakeoverCheckContext<'_>,
        instances: &ProcessorBranches,
        lists: &UnitBranchLists<'_>,
        claimant: Unit,
        checked: Vec<(BranchKeyFingerprint, PartitionKeyTakeover)>,
    ) {
        self.in_flight.remove(&claimant);
        let mut still_claiming = false;
        for (fingerprint, status) in checked {
            match status {
                PartitionKeyTakeover::Claiming => still_claiming = true,
                PartitionKeyTakeover::Taken => {
                    if let Some((_, task)) = find_live_by_fingerprint(instances, fingerprint) {
                        task.mark_claim_rest_taken();
                    }
                }
                PartitionKeyTakeover::Absent => {
                    if let Some((key, task)) = find_live_by_fingerprint(instances, fingerprint)
                        && task.needs_claim_rest_check()
                    {
                        let incarnation = instances
                            .incarnation_of(key)
                            .verified("the registry holds the key it just listed");
                        if lists.find(key, incarnation) == ListedLifetime::Named {
                            task.wake_claim_rest();
                        }
                    }
                }
            }
        }
        if still_claiming {
            self.check_resting_misplaced(context, instances, lists);
        }
    }

    fn spawn_if_idle(
        &mut self,
        context: &TakeoverCheckContext<'_>,
        claimant: Unit,
        fingerprints: Vec<BranchKeyFingerprint>,
    ) {
        if fingerprints.is_empty() || !self.in_flight.insert(claimant) {
            return;
        }
        let runtime = context.runtime.clone();
        let domain = context.domain.clone();
        let entity = context.entity.clone();
        let commands = context.commands.clone();
        let ended = context.ended.clone();
        let subject = PartitionClaimSubject {
            domain: domain.clone(),
            entity: entity.clone(),
            epoch: context.transition.epoch,
            holder: context.transition.unit,
            claimant,
        };
        nervix_primitives::task::spawn(async move {
            let result = runtime
                .until_partition_step(&domain, &entity, &ended, || {
                    let runtime = &runtime;
                    let subject = &subject;
                    let fingerprints = &fingerprints;
                    async move {
                        let statuses = runtime
                            .request_partition_claim_status(subject, fingerprints)
                            .await?;
                        if statuses.len() != fingerprints.len() {
                            return Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                                entity: subject.entity.clone(),
                                unit: subject.claimant,
                            }));
                        }
                        if statuses
                            .iter()
                            .all(|status| *status == PartitionKeyTakeover::Claiming)
                        {
                            // Every asked key is still being claimed by the claimant: wait for
                            // the claimant's next holdings publication before asking again.
                            return Err(Report::new(PartitionClaimError::Refused {
                                entity: subject.entity.clone(),
                                unit: subject.claimant,
                                failure: RemoteOperationFailure::not_ready(subject.operation()),
                            }));
                        }
                        Ok(statuses)
                    }
                })
                .await;
            let Some(result) = result else {
                return;
            };
            match result {
                Ok(statuses) => {
                    let checked = fingerprints.into_iter().zip(statuses).collect();
                    commands
                        .send(ProcessorNodeCommand::PartitionClaim(
                            ClaimProgress::CheckedTakeover { claimant, checked },
                        ))
                        .await
                        .means_shutdown("processor node supervisor");
                }
                Err(error) => {
                    warn!(
                        domain = domain.as_str(),
                        entity = %entity.identifier,
                        claimant = ?claimant,
                        error = %format_args!("{error:#}"),
                        "takeover check for resting misplaced branches ended without an answer"
                    );
                }
            }
        });
    }
}

enum ClaimantTarget {
    WakeNow,
    WaitForViews,
    Ask(Unit),
}

fn resolve_claimant_target(
    runtime: &Runtime,
    domain: &DomainName,
    parametrizer: &nervix_models::ParametrizerName,
    transition: &UnitPartitionTransition,
    key: &BranchKey,
    incarnation: u64,
) -> ClaimantTarget {
    match transition.target_of(&Some(key.clone())) {
        Some(KeyPartitionTarget::Known(target)) if target != transition.unit => {
            ClaimantTarget::Ask(target)
        }
        Some(KeyPartitionTarget::Given(given)) if given.claimant != transition.unit => {
            ClaimantTarget::Ask(given.claimant)
        }
        Some(KeyPartitionTarget::Known(_) | KeyPartitionTarget::Given(_)) | None => {
            ClaimantTarget::WakeNow
        }
        Some(KeyPartitionTarget::Unknown) => {
            match runtime.branch_partition_views_claimants_for_incarnation(
                domain,
                parametrizer,
                transition,
                key,
                incarnation,
            ) {
                None => ClaimantTarget::WaitForViews,
                Some(claimants) => match claimants.into_iter().next() {
                    Some(claimant) => ClaimantTarget::Ask(claimant),
                    None => ClaimantTarget::WakeNow,
                },
            }
        }
    }
}

fn find_live_by_fingerprint(
    instances: &ProcessorBranches,
    fingerprint: BranchKeyFingerprint,
) -> Option<(&Option<BranchKey>, &super::ProcessorBranchTask)> {
    instances.branches().find_map(|(key, slot)| {
        let concrete = key.as_ref()?;
        (concrete.fingerprint() == fingerprint)
            .then(|| slot.live().map(|task| (key, task)))
            .flatten()
    })
}
