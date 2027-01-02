//! How many senders on this node wait for a relay unit, and for how long, as the relay's steps
//! count it.
//!
//! Layer: data plane.
//!
//! - **Owns.** Where a relay unit keeps the wait series its senders here count in: from the first of
//!   them, or from when this node owns the unit, until the relay ends here.
//! - **Depends on.** The relay unit, and the node's metric owner, which records and renders the
//!   series.
//! - **Must not know.** What a sender waits for, or who reads the series.
//!
//! A step counts a sender exactly where its try to go on without waiting failed, and until the wait
//! that follows is over, however it ends. A sender waits on one node at a time, so the nodes' counts
//! add up.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch on its way into a relay counts in the series its unit keeps"
    )
)]

use nervix_interconnect::RelayUnitWaits;

use super::{relay_unit::RelayUnit, *};
use crate::metrics::{RelayWaits, SenderWait};

/// The wait series that the senders of one relay unit on this node share.
#[derive(Debug)]
pub(super) struct UnitWaits {
    kept: ArcSwap<KeptWaits>,
}

#[derive(Debug)]
enum KeptWaits {
    /// Nobody counted in this execution yet.
    None,
    Series(StdArc<RelayWaits>),
    /// The relay ended here. A sender that still waits keeps the series alive until it heard so.
    Ended,
}

impl UnitWaits {
    pub(super) fn new() -> Self {
        Self {
            kept: ArcSwap::from_pointee(KeptWaits::None),
        }
    }

    fn series(&self) -> Option<StdArc<RelayWaits>> {
        match &**self.kept.load() {
            KeptWaits::Series(waits) => Some(waits.clone()),
            KeptWaits::None | KeptWaits::Ended => None,
        }
    }

    /// Counts a send that found its place free, if a series is kept to count it in.
    fn count_free(&self, now: Instant) -> bool {
        match &**self.kept.load() {
            KeptWaits::Series(waits) => {
                waits.found_free(now);
                true
            }
            KeptWaits::None | KeptWaits::Ended => false,
        }
    }

    /// Keeps `waits` for the senders that come next, unless the relay ended here meanwhile.
    fn keep(&self, waits: &StdArc<RelayWaits>) {
        self.kept.rcu(|kept| match &**kept {
            KeptWaits::None | KeptWaits::Series(_) => StdArc::new(KeptWaits::Series(waits.clone())),
            KeptWaits::Ended => kept.clone(),
        });
    }

    /// Lets go of the series, because the relay ends here.
    pub(super) fn end(&self) {
        self.kept.store(StdArc::new(KeptWaits::Ended));
    }

    /// Keeps series again, because an execution begins to run the relay here.
    pub(super) fn begin(&self) {
        self.kept.rcu(|kept| match &**kept {
            KeptWaits::Ended => StdArc::new(KeptWaits::None),
            KeptWaits::None | KeptWaits::Series(_) => kept.clone(),
        });
    }
}

impl Runtime {
    /// Counts a sender that has to wait for `unit` of `relay` from now on, until what this gives
    /// back is dropped.
    pub(super) fn begin_relay_wait(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: &RelayUnit,
    ) -> SenderWait {
        RelayWaits::begin(self.relay_unit_waits(domain, relay, unit))
    }

    /// As [`Self::begin_relay_wait`], for a sender that waits until this node knows the unit.
    pub(super) fn begin_wait_for_relay_unit(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
    ) -> SenderWait {
        let waits = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a delivery that comes before the graph change it belongs to looks the series up once",
            self.resolve_relay_unit_waits(domain, relay, unit)
        );
        RelayWaits::begin(waits)
    }

    /// Counts a send to `unit` of `relay` that had to wait for nothing. `now` is a reading the
    /// sender took for something else.
    pub(super) fn count_free_relay_send(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: &RelayUnit,
        now: Instant,
    ) {
        if !unit.waits().count_free(now) {
            self.relay_unit_waits(domain, relay, unit).found_free(now);
        }
    }

    /// The series the senders of `unit` here count in, which the unit keeps from now on.
    pub(super) fn relay_unit_waits(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: &RelayUnit,
    ) -> StdArc<RelayWaits> {
        if let Some(waits) = unit.waits().series() {
            return waits;
        }
        let waits = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a relay unit finds its wait series once in each execution and keeps it",
            self.resolve_relay_unit_waits(domain, relay, unit.unit())
        );
        unit.waits().keep(&waits);
        waits
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "binds a relay unit's retained wait series once")
    )]
    fn resolve_relay_unit_waits(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
    ) -> StdArc<RelayWaits> {
        let dispatcher = self.inner.remote_dispatcher.load();
        self.inner.metrics.resolve_relay_waits(
            domain,
            relay,
            unit,
            dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
        )
    }

    /// How the senders on this node wait for `relay` now and waited lately: one entry for each unit
    /// this node owns, or had a sender for in the last fifteen minutes. A sender may wait for a unit
    /// that this node does not run yet.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "reads the relay's retained series for a description"
        )
    )]
    pub(crate) fn describe_relay_waits(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) -> Vec<RelayUnitWaits> {
        let mut owned = BTreeSet::new();
        if let Some(fanout) = self.relay_fanout(domain, relay) {
            for unit in fanout.units() {
                if unit.owned_metrics().is_some() {
                    owned.insert(unit.unit());
                }
            }
        }
        let mut units = self.inner.metrics.relay_unit_waits(domain, relay);
        units.retain(|waits| {
            waits.waiting > 0 || waits.last_fifteen_minutes.is_some() || owned.contains(&waits.unit)
        });
        units
    }
}

#[cfg(test)]
#[path = "relay_waits_tests.rs"]
mod tests;
