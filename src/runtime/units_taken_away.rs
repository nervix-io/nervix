//! Which units the swaps that run on this node end because the cluster took them from it.
//!
//! Layer: data plane.
//! - **Owns.** The names of those units for as long as their swap lasts, and the wait for one of
//!   them to be named.
//! - **Depends on.** The watch channel that carries the names to whoever waits.
//! - **Must not know.** Which node took a unit and why, or what a unit does once it hears of it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a swap names its units once, and only input that waits for a key's hand-over \
                  waits for a name"
    )
)]

use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use nervix_models::DomainNodeUnitRef;
use nervix_primitives::sync::watch;

/// Why a unit that was taken from this node refuses input that waits in it for another unit.
pub(in crate::runtime) const TAKEN_AWAY_REFUSAL: &str =
    "the unit was taken from this node while the record waited in it for its key to move";

/// The units that the swaps running on this node end because the cluster took them from it.
pub(super) struct UnitsTakenAway {
    units: watch::Sender<BTreeSet<DomainNodeUnitRef>>,
}

impl Default for UnitsTakenAway {
    fn default() -> Self {
        Self {
            units: watch::channel(BTreeSet::new()).0,
        }
    }
}

impl UnitsTakenAway {
    /// Names `units`, until the answer is dropped. A swap names only units that run here, and one
    /// swap at a time runs in a domain, so nobody else names any of them meanwhile.
    pub(super) fn name(&self, units: BTreeSet<DomainNodeUnitRef>) -> NamedUnits {
        self.units.send_if_modified(|named| {
            named.extend(units.iter().cloned());
            !units.is_empty()
        });
        NamedUnits {
            named: self.units.clone(),
            units,
        }
    }

    /// Resolves once `unit` is among the named units, at once when it is now.
    pub(super) async fn until_named(&self, unit: &DomainNodeUnitRef) {
        self.units
            .subscribe()
            .wait_for(|named| named.contains(unit))
            .await
            .assured("this borrows the sender, so the channel stays open");
    }
}

/// The units one swap named. Dropped, it takes the names back.
pub(super) struct NamedUnits {
    named: watch::Sender<BTreeSet<DomainNodeUnitRef>>,
    units: BTreeSet<DomainNodeUnitRef>,
}

impl Drop for NamedUnits {
    fn drop(&mut self) {
        self.named.send_if_modified(|named| {
            named.retain(|unit| !self.units.contains(unit));
            !self.units.is_empty()
        });
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use futures_util::FutureExt as _;
    use nervix_models::{ModelKind, ModelName, NodeRef, Unit};

    use super::*;
    use crate::runtime::test_fixtures::{domain, named};

    fn unit_of(domain_name: &str, partition: u32) -> DomainNodeUnitRef {
        let node = NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("distinct"));
        DomainNodeUnitRef::new(
            node.in_domain(&domain(domain_name)),
            Unit::partition(partition),
        )
    }

    /// A wait can begin before the swap that takes its unit away, or while that swap runs. Another
    /// partition of the same graph node goes on waiting, and so does the same one of another domain.
    #[nervix_primitives::test]
    async fn a_wait_ends_as_long_as_its_own_unit_is_named() {
        let taken_away = UnitsTakenAway::default();
        let unit = unit_of("sales", 1);
        let spared = [unit_of("sales", 5), unit_of("support", 1)];
        let mut begun_before = std::pin::pin!(taken_away.until_named(&unit));
        assert!(begun_before.as_mut().now_or_never().is_none());

        let named = taken_away.name(BTreeSet::from([unit.clone()]));
        assert!(begun_before.now_or_never().is_some());
        assert!(taken_away.until_named(&unit).now_or_never().is_some());
        for unit in &spared {
            assert!(taken_away.until_named(unit).now_or_never().is_none());
        }

        drop(named);
        assert!(taken_away.until_named(&unit).now_or_never().is_none());
    }

    /// Two domains can change at the same time. What one swap ends says nothing about the other.
    #[nervix_primitives::test]
    async fn a_swap_takes_back_only_the_units_it_named() {
        let taken_away = UnitsTakenAway::default();
        let [sales, support] = [unit_of("sales", 1), unit_of("support", 1)];
        let first = taken_away.name(BTreeSet::from([sales.clone()]));
        let _second = taken_away.name(BTreeSet::from([support.clone()]));

        drop(first);
        assert!(taken_away.until_named(&sales).now_or_never().is_none());
        assert!(taken_away.until_named(&support).now_or_never().is_some());
    }
}
