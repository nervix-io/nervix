//! Fault controls inside one node's entity swap, at two points. One is where the swap replaces a
//! named entity: its previous runtime, if this node ran one, has stopped, a processor's having
//! handed its branches over, and its replacement, if this node runs one, has not started yet. The
//! other is where it has rebound a reassigned entity: the replicated states of its placement are
//! bound to the roles the change gives this node, and the rest of the entity's step has not run.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The swap faults a scenario arms for one node and domain: a pause that holds one swap
//!   at either point, and a failure that makes every swap fail while it replaces an entity until the
//!   scenario clears it, which it refuses for an ingestor, whose step cannot fail once its change
//!   commits.
//! - **Depends on.** Vocabulary identities and the shared test pause.
//! - **Must not know.** Schedules, swap ordering, execution state or the runtime.

#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "owns test swap controls for one node and domain")
)]

use ahash::RandomState;
use nervix_models::{ClusterNodeName, DomainName, ModelKind, NodeRef, RelayName};
use nervix_primitives::{collections::DashMap, sync::Arc};

use super::{FaultInjection, TestPause};

/// The node and domain whose entity swaps a fault applies to.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub(super) struct EntitySwapFaultKey {
    node: ClusterNodeName,
    domain: DomainName,
}

impl EntitySwapFaultKey {
    fn new(node: &ClusterNodeName, domain: &DomainName) -> Self {
        Self {
            node: node.clone(),
            domain: domain.clone(),
        }
    }
}

/// A pause that holds the next swap at one point of its step over `entity`.
#[derive(Debug, Clone)]
struct EntitySwapPause {
    entity: NodeRef,
    pause: Arc<TestPause>,
}

/// The pauses armed at one point of a swap. Each holds one swap.
#[derive(Debug, Default)]
pub(super) struct EntitySwapPauses {
    armed: DashMap<EntitySwapFaultKey, EntitySwapPause, RandomState>,
}

impl EntitySwapPauses {
    fn arm(&self, key: EntitySwapFaultKey, entity: NodeRef) {
        self.armed.insert(
            key,
            EntitySwapPause {
                entity,
                pause: Arc::new(TestPause::default()),
            },
        );
    }

    /// The pause armed for `key`, which the scenario calls `named`.
    fn armed(&self, key: &EntitySwapFaultKey, named: &str) -> Arc<TestPause> {
        let Some(armed) = self.armed.get(key) else {
            panic!(
                "no {named} pause is armed for domain '{}' on node '{}'",
                key.domain.as_str(),
                key.node.as_str()
            );
        };
        armed.pause.clone()
    }

    /// Holds the swap of `key` that steps over `entity`, when a scenario armed that pause, until
    /// the scenario releases it. A scenario can arm the next pause before the swap has left this
    /// one, so the swap takes only this one away.
    async fn hold_if_armed(&self, key: EntitySwapFaultKey, entity: &NodeRef) {
        let pause = match self.armed.get(&key) {
            Some(armed) if armed.entity == *entity => armed.pause.clone(),
            Some(_) | None => return,
        };
        pause.reach();
        pause.wait_until_released().await;
        self.armed
            .remove_if(&key, |_, armed| Arc::ptr_eq(&armed.pause, &pause));
    }
}

impl FaultInjection {
    /// Replaces `window` when this node applies a capacity change to `relay`. A scenario can
    /// exercise the window's local swap and retry without changing any persisted state identity.
    pub fn swap_window_on_relay_capacity_change(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        relay: RelayName,
        window: NodeRef,
    ) {
        assert_eq!(window.kind, ModelKind::WindowProcessor);
        self.inner
            .window_swaps_on_relay_capacity
            .insert(EntitySwapFaultKey::new(node, domain), (relay, window));
    }

    pub(crate) fn window_swap_for_relay_capacity_change(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        relay: &RelayName,
    ) -> Option<NodeRef> {
        let swap = self
            .inner
            .window_swaps_on_relay_capacity
            .get(&EntitySwapFaultKey::new(node, domain))?;
        let (target, window) = swap.value();
        (target == relay).then(|| window.clone())
    }

    pub(crate) fn complete_window_swap_for_relay_capacity_change(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
    ) {
        self.inner
            .window_swaps_on_relay_capacity
            .remove(&EntitySwapFaultKey::new(node, domain));
    }

    /// Makes every entity swap of `domain` on `node` fail while it replaces `entity`, until
    /// [`Self::clear_entity_swap_failures_on`].
    ///
    /// An ingestor's step only stops its units, and nothing after a change commits may fail it,
    /// so a failure cannot be armed for an ingestor: a scenario that arms one tests a state a
    /// committed change never reaches.
    pub fn fail_entity_swaps_while_replacing_on(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        entity: NodeRef,
    ) {
        assert_ne!(
            entity.kind,
            ModelKind::Ingestor,
            "an ingestor's step of a committed change cannot fail, so no swap failure is armed \
             for ingestor '{}'",
            entity.identifier.as_str()
        );
        self.inner
            .entity_swap_replacement_failures
            .insert(EntitySwapFaultKey::new(node, domain), entity);
    }

    /// Lets the entity swaps of `domain` on `node` run without the failure armed above.
    pub fn clear_entity_swap_failures_on(&self, node: &ClusterNodeName, domain: &DomainName) {
        self.inner
            .entity_swap_replacement_failures
            .remove(&EntitySwapFaultKey::new(node, domain));
    }

    /// Holds the next entity swap of `domain` on `node` while it replaces `entity`, until the
    /// scenario releases it.
    pub fn pause_entity_swap_while_replacing_on(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        entity: NodeRef,
    ) {
        self.inner
            .entity_swap_replacement_pauses
            .arm(EntitySwapFaultKey::new(node, domain), entity);
    }

    /// Waits until the swap armed above holds at its replacement pause.
    pub async fn wait_for_entity_swap_replacement_pause(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
    ) {
        let pause = self.entity_swap_replacement_pause(node, domain);
        pause.wait_until_reached().await;
    }

    /// Releases the swap held at its replacement pause.
    pub fn release_entity_swap_replacement_pause(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
    ) {
        let pause = self.entity_swap_replacement_pause(node, domain);
        pause.release();
    }

    fn entity_swap_replacement_pause(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
    ) -> Arc<TestPause> {
        self.inner.entity_swap_replacement_pauses.armed(
            &EntitySwapFaultKey::new(node, domain),
            "entity swap replacement",
        )
    }

    /// Holds a swap of `domain` on `node` that is replacing `entity`, when a scenario armed that
    /// pause, until the scenario releases it. The pause holds one swap.
    pub(crate) async fn pause_entity_swap_while_replacing_if_armed(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        entity: &NodeRef,
    ) {
        self.inner
            .entity_swap_replacement_pauses
            .hold_if_armed(EntitySwapFaultKey::new(node, domain), entity)
            .await;
    }

    /// Holds the next entity swap of `domain` on `node` that rebinds the reassigned `entity`, once
    /// its placement is bound, until the scenario releases it.
    pub fn pause_entity_rebind_on(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        entity: NodeRef,
    ) {
        self.inner
            .entity_rebind_pauses
            .arm(EntitySwapFaultKey::new(node, domain), entity);
    }

    /// Waits until the swap armed above holds at its rebind pause.
    pub async fn wait_for_entity_rebind_pause(&self, node: &ClusterNodeName, domain: &DomainName) {
        let pause = self.entity_rebind_pause(node, domain);
        pause.wait_until_reached().await;
    }

    /// Releases the swap held at its rebind pause.
    pub fn release_entity_rebind_pause(&self, node: &ClusterNodeName, domain: &DomainName) {
        let pause = self.entity_rebind_pause(node, domain);
        pause.release();
    }

    fn entity_rebind_pause(&self, node: &ClusterNodeName, domain: &DomainName) -> Arc<TestPause> {
        self.inner
            .entity_rebind_pauses
            .armed(&EntitySwapFaultKey::new(node, domain), "entity rebind")
    }

    /// Holds a swap of `domain` on `node` that has rebound `entity`, when a scenario armed that
    /// pause, until the scenario releases it. The pause holds one swap.
    pub(crate) async fn pause_rebound_entity_if_armed(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        entity: &NodeRef,
    ) {
        self.inner
            .entity_rebind_pauses
            .hold_if_armed(EntitySwapFaultKey::new(node, domain), entity)
            .await;
    }

    /// Whether a swap of `domain` on `node` that is replacing `entity` fails there.
    pub(crate) fn entity_swap_fails_while_replacing(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        entity: &NodeRef,
    ) -> bool {
        let key = EntitySwapFaultKey::new(node, domain);
        match self.inner.entity_swap_replacement_failures.get(&key) {
            Some(armed) => *armed == *entity,
            None => false,
        }
    }
}
