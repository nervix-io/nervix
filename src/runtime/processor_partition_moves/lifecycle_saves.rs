//! Saves a processor partition's branch lifecycle for moved-key claims and forgets.
//!
//! Layer: data plane.
//!
//! - **Owns.** Starting and finishing the save owed to claims and forgets.
//! - **Depends on.** The processor partition move owner, its branch parts and the runtime state store.
//! - **Must not know.** Plexus text, placement planning or transition retirement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a processor partition saves its branch lifecycle once for each group of claims \
                  and forgets"
    )
)]

use nervix_models::DomainName;
use tracing::debug;

use super::{
    super::{
        BranchTemplate, ProcessorParts, ProcessorRuntimeContext, Runtime,
        branch_lru_state::{BranchLifecycle as _, BranchLruSnapshotError},
        branch_runtime::branch_lru_placement,
        claimed_lifecycle::{ClaimedLifecycleSave, LifecycleSaveEnd},
    },
    ProcessorPartitionMoves,
};

impl ProcessorPartitionMoves {
    /// Starts storing the lifecycle `parts` form as `save`, when a claim was installed or a key
    /// forgotten since the last save started and none runs. One save covers all of them that came
    /// before it starts. Forgotten keys leave the published holdings after the assigned replicas
    /// confirm the saved lifecycle. So while a settled removal has yet to be offered to them, they
    /// are offered whichever save comes next, also when the one that was made for it failed, unless
    /// that save leaves out a key whose claimant may still lack a replica with it.
    pub(in crate::runtime) fn store_owed_lifecycle(
        &mut self,
        save: &mut ClaimedLifecycleSave,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        parts: &ProcessorParts,
    ) {
        if save.runs() {
            return;
        }
        let runtime = &context.runtime_handle;
        self.release_replicated_withheld_forgets(runtime, &context.domain);
        let holdings = &self.holdings;
        let Some(due) = self
            .lifecycle
            .take_due_save(|settled| holdings.may_offer_removals(settled))
        else {
            return;
        };
        match branch_lru_placement(runtime, &context.domain, template) {
            Ok(placement) => {
                let revision = parts.version();
                let branches = parts.snapshot_entries();
                let transition = Some(parts.stored_transition(self.transition.epoch));
                save.start(runtime, placement, revision, branches, transition, due);
            }
            Err(error) => {
                let error = error.change_context(BranchLruSnapshotError::Unplaced);
                self.report_failed_save(&context.domain, &error);
            }
        }
    }

    /// Takes the end of the save [`Self::store_owed_lifecycle`] started, or nothing when the
    /// runtime ended it as it shut down. Returns whether the unit's own snapshot is due now, because
    /// a claim waits for a lifecycle that is too large for a save beside the unit's loop. A
    /// settled forget normally has its saved removal offered with the next paced offer of the unit's
    /// changed branches; if this save is too large, the unit's regular snapshot offers it instead.
    ///
    /// A failed save is reported and not repeated: its claims and forgets wait for the unit's next
    /// snapshot, or for whatever else stores the lifecycle before it.
    pub(in crate::runtime) fn lifecycle_saved(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        saved: Option<LifecycleSaveEnd>,
        parts: &ProcessorParts,
    ) -> bool {
        match saved {
            Some(LifecycleSaveEnd::Stored { revision, offered }) => {
                if offered {
                    self.observe_offered_lifecycle(runtime, domain, revision, parts);
                } else {
                    self.observe_stored_lifecycle(runtime, domain, revision, parts);
                }
            }
            Some(LifecycleSaveEnd::Failed(error)) => self.report_failed_save(domain, &error),
            Some(LifecycleSaveEnd::Oversized(error)) => {
                debug!(
                    domain = domain.as_str(),
                    processor = self.entity.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "the branch lifecycle that keys moved into or out of is too large for a save \
                     of its own; the unit's snapshot stores it"
                );
                return self.lifecycle.awaits_claim();
            }
            // The unit ends, and its own end decides what its claims and forgets do.
            Some(LifecycleSaveEnd::Withdrawn) | None => {}
        }
        false
    }
}
