//! Holding a clock authority before it installs a domain's clock, for scenarios of a receiver that
//! attaches to an authority that has not applied the domain's clock yet.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Domain-scoped holds of the clock controller that is about to install a domain's
//!   attachment slot as its authority, and which node reached each hold.
//! - **Depends on.** Typed domain and node names and the shared pause primitive.
//! - **Must not know.** Authority selection, attachment decisions or progress delivery.

use ahash::RandomState;
use meticulous::OptionExt as _;
use nervix_models::{ClusterNodeName, DomainName};
use nervix_primitives::{
    collections::DashMap,
    sync::{Arc, CancellationToken},
};

use crate::fault_injection::{FaultInjection, TestPause};

/// One-shot, domain-scoped holds of the clock controller about to install a domain's clock as its
/// authority, and the node whose controller reached each.
#[derive(Debug, Default)]
pub(super) struct ClockAuthorityInstallationHolds {
    /// Cloned by the held controller, so each outlives its map guard.
    holds: DashMap<String, Arc<TestPause>, RandomState>,
    holders: DashMap<String, ClusterNodeName, RandomState>,
}

impl FaultInjection {
    /// Holds the clock controller of the node that next installs `domain`'s clock as its
    /// authority, just before it installs it, until the hold is released.
    pub fn hold_domain_clock_authority_installation(&self, domain: impl Into<String>) {
        let domain = domain.into().to_ascii_lowercase();
        self.inner
            .domain_clock_hooks
            .authority_installations
            .holders
            .remove(&domain);
        self.inner
            .domain_clock_hooks
            .authority_installations
            .holds
            .insert(domain, Arc::new(TestPause::default()));
    }

    /// Waits until a node's clock controller reached the hold of `domain`, and answers which node
    /// it is.
    pub async fn wait_for_domain_clock_authority_installation_hold(
        &self,
        domain: &str,
    ) -> ClusterNodeName {
        let domain = domain.to_ascii_lowercase();
        // The map's guard ends with this block, before the wait.
        let pause = {
            let Some(pause) = self
                .inner
                .domain_clock_hooks
                .authority_installations
                .holds
                .get(&domain)
            else {
                panic!("no installation hold is armed for domain '{domain}'");
            };
            pause.value().clone()
        };
        pause.wait_until_reached().await;
        self.inner
            .domain_clock_hooks
            .authority_installations
            .holders
            .get(&domain)
            .map(|holder| holder.value().clone())
            .assured("a controller records its node before it reaches the hold")
    }

    /// Releases the hold of `domain`, so its authority installs the domain's clock. The hold is
    /// one-shot: a later installation of the domain is not held again.
    pub fn release_domain_clock_authority_installation(&self, domain: &str) {
        let domain = domain.to_ascii_lowercase();
        if let Some((_, pause)) = self
            .inner
            .domain_clock_hooks
            .authority_installations
            .holds
            .remove(&domain)
        {
            pause.release();
        }
    }

    /// Holds the clock controller of `node` while a hold is armed for one of `domains`, the
    /// clocks it is about to install as their authority, until the hold is released or
    /// `shutdown` ends the wait.
    pub(crate) async fn hold_domain_clock_authority_installation_if_armed<'domain>(
        &self,
        domains: impl IntoIterator<Item = &'domain DomainName>,
        node: &ClusterNodeName,
        shutdown: &CancellationToken,
    ) {
        for domain in domains {
            let key = domain.as_str().to_ascii_lowercase();
            let Some(pause) = self
                .inner
                .domain_clock_hooks
                .authority_installations
                .holds
                .get(&key)
                .map(|pause| pause.value().clone())
            else {
                continue;
            };
            self.inner
                .domain_clock_hooks
                .authority_installations
                .holders
                .insert(key, node.clone());
            pause.reach();
            nervix_primitives::select! {
                _ = shutdown.cancelled() => return,
                _ = pause.wait_until_released() => {}
            }
        }
    }
}
