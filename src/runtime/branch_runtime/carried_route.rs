//! Route-scoped carry buffer for waiting ingestor and reingestor batches across a local in-place
//! swap.
//!
//! Layer: data plane.
//!
//! - **Owns.** Keying carried route items by `(domain, owner, root_relay)` (never by branch),
//!   dropping abandoned confirmed broker batches, and draining or refusing carried items on
//!   replacement start or teardown.
//! - **Depends on.** `Runtime`, `RelayRecordBatch`, `EntrypointInput`, and `AckSet`.
//! - **Must not know.** Partition scheduling, consensus, or connector protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "carries waiting batches once across a local in-place route swap or teardown"
    )
)]

use super::*;

/// Identifies one parametrized route across an in-place unit swap on this node.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(in crate::runtime) struct CarriedRouteKey {
    pub(in crate::runtime) domain: DomainName,
    pub(in crate::runtime) owner: NodeUnitRef,
    pub(in crate::runtime) root_relay: RelayName,
}

/// One route item carried from an outgoing ingestor or reingestor route to its local replacement.
pub(in crate::runtime) enum CarriedRouteItem {
    Prepared(RelayRecordBatch),
    Raw(EntrypointInput),
}

impl CarriedRouteItem {
    fn acks(&self) -> &[AckSet] {
        match self {
            Self::Prepared(batch) => &batch.acks,
            Self::Raw(input) => &input.acks,
        }
    }

    pub(super) fn is_abandoned(&self) -> bool {
        let acks = self.acks();
        !acks.is_empty() && acks.iter().all(AckSet::is_abandoned)
    }

    pub(super) fn refuse(&self, reason: &str) {
        for ack in self.acks() {
            ack.no_ack(reason);
        }
    }
}

impl Runtime {
    /// Appends non-abandoned carried route items for `key` so the local replacement route processes
    /// them first in FIFO order.
    pub(in crate::runtime) fn store_carried_route_items(
        &self,
        key: CarriedRouteKey,
        items: std::collections::VecDeque<CarriedRouteItem>,
    ) {
        let kept = items
            .into_iter()
            .filter(|item| !item.is_abandoned())
            .collect::<std::collections::VecDeque<_>>();
        if kept.is_empty() {
            return;
        }
        self.inner
            .carried_route_items
            .entry(key)
            .or_default()
            .extend(kept);
    }

    /// Prepends non-abandoned carried route items ahead of any already queued for `key` (for
    /// batches that had already been handed to branch execution before an in-place swap).
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "carries waiting ingestor or reingestor batches once across a local in-place \
                      swap"
        )
    )]
    pub(in crate::runtime) fn prepend_carried_route_items(
        &self,
        key: CarriedRouteKey,
        items: std::collections::VecDeque<CarriedRouteItem>,
    ) {
        let kept = items
            .into_iter()
            .filter(|item| !item.is_abandoned())
            .collect::<Vec<_>>();
        if kept.is_empty() {
            return;
        }
        let mut entry = self.inner.carried_route_items.entry(key).or_default();
        for item in kept.into_iter().rev() {
            entry.push_front(item);
        }
    }

    /// Takes any items carried from the outgoing copy of `key`.
    pub(in crate::runtime) fn take_carried_route_items(
        &self,
        key: &CarriedRouteKey,
    ) -> std::collections::VecDeque<CarriedRouteItem> {
        match self.inner.carried_route_items.remove(key) {
            Some((_, items)) => items,
            None => std::collections::VecDeque::new(),
        }
    }

    /// Refuses and removes any carried route items belonging to `domain`.
    pub(in crate::runtime) fn clear_carried_route_items_for_domain(
        &self,
        domain: &DomainName,
        reason: &str,
    ) {
        let keys = self
            .inner
            .carried_route_items
            .iter()
            .filter(|entry| &entry.key().domain == domain)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in keys {
            if let Some((_, items)) = self.inner.carried_route_items.remove(&key) {
                for item in items {
                    if !item.is_abandoned() {
                        item.refuse(reason);
                    }
                }
            }
        }
    }

    /// Refuses and removes any carried route items belonging to `entity` in `domain`.
    pub(in crate::runtime) fn clear_carried_route_items_for_entity(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        reason: &str,
    ) {
        let keys = self
            .inner
            .carried_route_items
            .iter()
            .filter(|entry| &entry.key().domain == domain && &entry.key().owner.node == entity)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in keys {
            if let Some((_, items)) = self.inner.carried_route_items.remove(&key) {
                for item in items {
                    if !item.is_abandoned() {
                        item.refuse(reason);
                    }
                }
            }
        }
    }
}
