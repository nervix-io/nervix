//! A destination that loses the copy a planned move prepared on it, for public scenarios.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Which node loses the next copy of a domain's state that a planned move prepared on
//!   it, just before the node would install it, as when its storage lost the copy after the move
//!   switched.
//! - **Depends on.** Vocabulary identities and the shared test injector.
//! - **Must not know.** How a copy is prepared, stored, installed or fetched again.

use ahash::RandomState;
use nervix_models::{ClusterNodeName, DomainName};
use nervix_primitives::collections::DashMap;

use super::FaultInjection;

/// A node and a domain whose next installed copy the node loses.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LostCopyTarget {
    node: ClusterNodeName,
    domain: DomainName,
}

/// The nodes that lose the next copy of a domain's state they would install.
#[derive(Debug, Default)]
pub(super) struct LostHandoffCopies(DashMap<LostCopyTarget, (), RandomState>);

impl FaultInjection {
    /// Makes `node` lose the next copy of `domain`'s state that a planned move prepared on it, just
    /// before it would install it. The loss happens once.
    pub fn lose_next_handoff_copy(&self, node: ClusterNodeName, domain: DomainName) {
        self.inner
            .lost_handoff_copies
            .0
            .insert(LostCopyTarget { node, domain }, ());
    }

    /// Whether `node` loses the copy of `domain`'s state it is about to install, which uses up the
    /// loss a scenario armed.
    pub(crate) fn take_lost_handoff_copy(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
    ) -> bool {
        self.inner
            .lost_handoff_copies
            .0
            .remove(&LostCopyTarget {
                node: node.clone(),
                domain: domain.clone(),
            })
            .is_some()
    }
}
