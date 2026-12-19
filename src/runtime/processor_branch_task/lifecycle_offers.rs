//! A processor unit's offer of its branch lifecycle to its replicas when branches appeared.
//!
//! Layer: data plane.
//!
//! - **Owns.** Storing and offering a processor unit's lifecycle when the offer its new branches
//!   ask for is due, and whom that offer reaches.
//! - **Depends on.** The shared pacing of lifecycle offers, the unit's branch registry, its state
//!   placement and the store-then-offer path of its periodic lifecycle snapshot.
//! - **Must not know.** What a branch's state holds, how a replica fetches the lifecycle, Plexus
//!   text or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::{lifecycle_offers::LifecycleOffers, state_replication::LifecycleAudience};

impl LifecycleOffers {
    /// Store and offer the lifecycle of `instances` to the unit's replicas when the offer its new
    /// branches ask for is due. Returns whether it made one. Only a unit whose branches publish
    /// state owes one, since only their replicas wait for a lifecycle to name a branch, and none of
    /// a processor whose new branch is offered as it is installed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "branches that appeared share one stored offer of their unit's lifecycle \
                      every publication interval"
        )
    )]
    pub(super) fn offer_due(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
        last_persisted_lru_lsm: &mut u64,
    ) -> bool {
        if template.offers_lifecycle_as_branches_appear() {
            return false;
        }
        let entered = instances.appearances();
        if self.asks_audience(entered) {
            let audience = match branch_lru_placement(runtime, domain, template) {
                Ok(placement) => runtime.lifecycle_audience(&placement),
                // Without the unit's published identity no branch of it can place the state it
                // would publish either.
                Err(_) => LifecycleAudience::NoPublishedState,
            };
            self.follow(entered, audience);
        }
        if !self.is_due() {
            return false;
        }
        if let Err(error) = persist_branch_lru_snapshot(
            runtime,
            domain,
            template,
            instances,
            last_persisted_lru_lsm,
        ) {
            // The next branch that appears, or the next lifecycle snapshot, names these branches.
            warn!(
                domain = domain.as_str(),
                processor = template.owner.node.identifier.as_str(),
                error = %format_args!("{error:#}"),
                "failed to offer new processor branches to their replicas"
            );
        }
        self.published(
            instances.appearances(),
            *runtime.inner.state_publication_interval.value(),
        );
        true
    }
}
