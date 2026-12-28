//! The freeze of a unit for as long as planned moves copy its state.
//!
//! Layer: data plane.
//! - **Owns.** Which moves freeze a unit of this node, how far each has come with it, and the wait
//!   for a change of that.
//! - **Depends on.** The unit's retained slot, the identity of a move, and the count of the unit's
//!   work.
//! - **Must not know.** Which gates a move holds, how its drain settles, or what a frozen unit does.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a planned move freezes a unit and lifts that freeze once, and a task resolves \
                  the unit's retained slot as it starts"
    )
)]

use super::*;

/// Watches one entity's ownership-handoff freeze for a task that must not publish while it is held.
///
/// The watch registers for the next freeze change before it reads the freeze, because a release
/// that lands between a read and a registration wakes nothing: the waiter did not exist yet. A task
/// that missed one keeps a stale freeze, and a stale freeze disables exactly the arms that would
/// wake it again, so its force-flush obligation can outlive the handoff that raised it.
/// Coordination owners mutate only on handoff engagement, copy and release, and a unit around the
/// hand-over of its branches. Tasks retain this slot.
#[derive(Debug)]
pub(in crate::runtime) struct OwnershipHandoffFreezeState {
    pub(super) published: ArcSwap<OwnershipHandoffFreezes>,
    pub(super) changed: Notify,
}

/// What moves did with a unit up to one moment.
#[derive(Debug, Clone, Default)]
pub(super) struct OwnershipHandoffFreezes {
    /// The moves that freeze the unit, each with how far it has come with it.
    pub(super) moves: BTreeMap<CoordinationIdentity, FrozenUnit>,
    /// How many moves began to freeze the unit so far. It never falls, so whoever reads it twice also
    /// learns of a move that began and ended in between.
    begun: u64,
    /// How many hand-overs of the unit's branches run. Each began while its move froze the unit, and
    /// the unit stays frozen until all of them ended, also when their moves are over before that.
    pub(super) handing_over: usize,
}

impl OwnershipHandoffFreezes {
    fn is_frozen(&self) -> bool {
        !self.moves.is_empty() || self.handing_over > 0
    }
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
            published: ArcSwap::from_pointee(OwnershipHandoffFreezes::default()),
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
        if self.published.load().moves.contains_key(&coordination) {
            return;
        }
        let preceding = self.published.rcu(|current| {
            if current.moves.contains_key(&coordination) {
                return current.clone();
            }
            let mut freezes = (**current).clone();
            freezes
                .moves
                .insert(coordination.clone(), FrozenUnit::Drained);
            freezes.begun = freezes
                .begun
                .checked_add(1)
                .assured("fewer than 2^64 moves ever begin to freeze a unit");
            StdArc::new(freezes)
        });
        if !preceding.moves.contains_key(&coordination) {
            self.changed.notify_waiters();
        }
    }

    /// Records that the move `coordination` copied the unit's state for its next owner. Answers
    /// whether the move still freezes the unit: one that ended has nothing to copy it for.
    #[must_use]
    pub(in crate::runtime) fn mark_copied(&self, coordination: &CoordinationIdentity) -> bool {
        let preceding = self
            .published
            .rcu(|current| match current.moves.get(coordination) {
                Some(FrozenUnit::Drained) => {
                    let mut freezes = (**current).clone();
                    freezes
                        .moves
                        .insert(coordination.clone(), FrozenUnit::Copied);
                    StdArc::new(freezes)
                }
                Some(FrozenUnit::Copied) | None => current.clone(),
            });
        match preceding.moves.get(coordination) {
            Some(FrozenUnit::Drained) => {
                self.changed.notify_waiters();
                true
            }
            Some(FrozenUnit::Copied) => true,
            None => false,
        }
    }

    pub(in crate::runtime) fn remove(&self, coordination: &CoordinationIdentity) {
        if !self.published.load().moves.contains_key(coordination) {
            return;
        }
        let preceding = self.published.rcu(|current| {
            if !current.moves.contains_key(coordination) {
                return current.clone();
            }
            let mut freezes = (**current).clone();
            freezes.moves.remove(coordination);
            StdArc::new(freezes)
        });
        if preceding.moves.contains_key(coordination) {
            self.changed.notify_waiters();
        }
    }

    pub(in crate::runtime) fn is_frozen(&self) -> bool {
        self.published.load().is_frozen()
    }

    pub(in crate::runtime) fn contains(&self, coordination: &CoordinationIdentity) -> bool {
        self.published.load().moves.contains_key(coordination)
    }

    /// Whether a move copied the unit's state for its next owner and has not ended.
    pub(in crate::runtime) fn is_copied(&self) -> bool {
        self.published
            .load()
            .moves
            .values()
            .any(|unit| *unit == FrozenUnit::Copied)
    }
}

#[derive(Clone)]
pub(in crate::runtime) struct OwnershipHandoffFreezeWatch {
    pub(super) state: Arc<OwnershipHandoffFreezeState>,
}

/// One observation of an entity's ownership-handoff freeze, with the wait that outlives it.
pub(in crate::runtime) struct OwnershipHandoffFreeze<'watch> {
    frozen: bool,
    begun: u64,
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
        let freezes = self.state.published.load();
        OwnershipHandoffFreeze {
            frozen: freezes.is_frozen(),
            begun: freezes.begun,
            changed,
        }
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

    /// How many moves had begun to freeze the unit by the time of this observation, whether they
    /// still do or not.
    pub(in crate::runtime) fn begun(&self) -> u64 {
        self.begun
    }

    /// The wait for the next freeze change, registered before the freeze above was read.
    pub(in crate::runtime) fn changed(self) -> nervix_primitives::sync::futures::Notified<'watch> {
        self.changed
    }
}
