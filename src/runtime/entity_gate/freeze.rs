//! Per-unit ownership-handoff freeze state and watches.
//!
//! Layer: data plane.
//! - **Owns.** Recording which moves freeze a unit, whether a move has copied its state, and
//!   observing freeze changes without missing a wake.
//! - **Depends on.** Coordination identities, node quiesce counters, and runtime freeze registries.
//! - **Must not know.** How moves are coordinated across nodes or how gates are held.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above"),
    nervix::context(
        lifecycle,
        reason = "entity registration and transaction engagement resolve retained freeze owners"
    )
)]

use super::*;

/// Watches one entity's ownership-handoff freeze for a task that must not publish while it is held.
///
/// The watch registers for the next freeze change before it reads the freeze, because a release
/// that lands between a read and a registration wakes nothing: the waiter did not exist yet. A task
/// that missed one keeps a stale freeze, and a stale freeze disables exactly the arms that would
/// wake it again, so its force-flush obligation can outlive the handoff that raised it.
/// Coordination owners mutate only on handoff engagement, copy and release. Tasks retain this slot.
#[derive(Debug)]
pub(in crate::runtime) struct OwnershipHandoffFreezeState {
    /// The moves that freeze the unit, each with how far it has come with it.
    pub(super) published: ArcSwap<BTreeMap<CoordinationIdentity, FrozenUnit>>,
    changed: Notify,
}

/// How far a move has come with a unit it froze.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FrozenUnit {
    /// The unit starts no work of its own, and its state can be copied.
    Drained,
    /// The unit's state was copied for its next owner. An owner that answers other nodes, as a
    /// parametrizer partition's does, rests from here on: a move holds back no relay for it.
    Copied,
}

impl Default for OwnershipHandoffFreezeState {
    fn default() -> Self {
        Self {
            published: ArcSwap::from_pointee(BTreeMap::new()),
            changed: Notify::new(),
        }
    }
}

impl OwnershipHandoffFreezeState {
    /// The freeze of `unit` on this node. It stays the same for as long as this node knows the
    /// unit's domain, whatever moves the unit and whatever runs it.
    pub(in crate::runtime) fn of_unit(runtime: &Runtime, unit: DomainNodeUnitRef) -> Arc<Self> {
        runtime
            .inner
            .frozen_ownership_handoff_entities
            .entry(unit)
            .or_default()
            .clone()
    }

    pub(in crate::runtime) fn insert(&self, coordination: CoordinationIdentity) {
        if self.published.load().contains_key(&coordination) {
            return;
        }
        let preceding = self.published.rcu(|current| {
            if current.contains_key(&coordination) {
                return current.clone();
            }
            let mut moves = (**current).clone();
            moves.insert(coordination.clone(), FrozenUnit::Drained);
            StdArc::new(moves)
        });
        if !preceding.contains_key(&coordination) {
            self.changed.notify_waiters();
        }
    }

    /// Records that the move `coordination` copied the unit's state for its next owner. Answers
    /// whether the move still freezes the unit: one that ended has nothing to copy it for.
    #[must_use]
    pub(in crate::runtime) fn mark_copied(&self, coordination: &CoordinationIdentity) -> bool {
        let preceding = self
            .published
            .rcu(|current| match current.get(coordination) {
                Some(FrozenUnit::Drained) => {
                    let mut moves = (**current).clone();
                    moves.insert(coordination.clone(), FrozenUnit::Copied);
                    StdArc::new(moves)
                }
                Some(FrozenUnit::Copied) | None => current.clone(),
            });
        match preceding.get(coordination) {
            Some(FrozenUnit::Drained) => {
                self.changed.notify_waiters();
                true
            }
            Some(FrozenUnit::Copied) => true,
            None => false,
        }
    }

    pub(in crate::runtime) fn remove(&self, coordination: &CoordinationIdentity) {
        if !self.published.load().contains_key(coordination) {
            return;
        }
        let preceding = self.published.rcu(|current| {
            if !current.contains_key(coordination) {
                return current.clone();
            }
            let mut moves = (**current).clone();
            moves.remove(coordination);
            StdArc::new(moves)
        });
        if preceding.contains_key(coordination) {
            self.changed.notify_waiters();
        }
    }

    pub(in crate::runtime) fn is_frozen(&self) -> bool {
        !self.published.load().is_empty()
    }

    pub(in crate::runtime) fn contains(&self, coordination: &CoordinationIdentity) -> bool {
        self.published.load().contains_key(coordination)
    }

    /// Whether a move copied the unit's state for its next owner and has not ended.
    pub(in crate::runtime) fn is_copied(&self) -> bool {
        self.published
            .load()
            .values()
            .any(|unit| *unit == FrozenUnit::Copied)
    }
}

#[derive(Clone)]
pub(in crate::runtime) struct OwnershipHandoffFreezeWatch {
    state: Arc<OwnershipHandoffFreezeState>,
}

/// One observation of an entity's ownership-handoff freeze, with the wait that outlives it.
pub(in crate::runtime) struct OwnershipHandoffFreeze<'watch> {
    frozen: bool,
    changed: nervix_primitives::sync::futures::Notified<'watch>,
}

impl OwnershipHandoffFreezeWatch {
    #[cfg(any(test, feature = "benchmarks"))]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "resolve the entity freeze watch before admitted execution"
        )
    )]
    pub(in crate::runtime) fn new(runtime: &Runtime, entity: DomainNodeRef) -> Self {
        Self::for_unit(runtime, DomainNodeUnitRef::single(entity))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "resolve the exact unit freeze watch before admitted execution"
        )
    )]
    pub(in crate::runtime) fn for_unit(runtime: &Runtime, unit: DomainNodeUnitRef) -> Self {
        Self::over(OwnershipHandoffFreezeState::of_unit(runtime, unit))
    }

    pub(super) fn over(state: Arc<OwnershipHandoffFreezeState>) -> Self {
        Self { state }
    }

    /// Counts work the unit starts by itself, such as a timer that fell due, unless the unit is
    /// frozen. The count is raised before the freeze is read, and a drain that freezes the unit reads
    /// the count once more after it published the freeze, so one of the two sees the other.
    pub(in crate::runtime) fn begin_own_work(
        &self,
        counters: &Arc<NodeQuiesceCounters>,
    ) -> Option<NodeQuiesceWorkGuard> {
        let work = NodeQuiesceWorkGuard::begin(counters.clone());
        if self.state.is_frozen() {
            return None;
        }
        Some(work)
    }

    /// One observation of the entity's freeze, with its wait registered before the read.
    pub(in crate::runtime) fn observe(&self) -> OwnershipHandoffFreeze<'_> {
        let changed = self.state.changed.notified();
        let frozen = self.state.is_frozen();
        OwnershipHandoffFreeze { frozen, changed }
    }

    /// Waits until the unit is not frozen.
    pub(in crate::runtime) async fn thawed(&self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let freeze = self.observe();
            if !freeze.is_frozen() {
                return;
            }
            freeze.changed().await;
        }
    }
}

impl<'watch> OwnershipHandoffFreeze<'watch> {
    pub(in crate::runtime) fn is_frozen(&self) -> bool {
        self.frozen
    }

    /// The wait for the next freeze change, registered before the freeze above was read.
    pub(in crate::runtime) fn changed(self) -> nervix_primitives::sync::futures::Notified<'watch> {
        self.changed
    }
}
