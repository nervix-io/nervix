//! How long a relay unit keeps the series that its senders on this node count in.
//!
//! Layer: test harness.
//!
//! - **Owns.** That a unit keeps one series through an execution of its relay and none of an
//!   execution that ended.
//! - **Depends on.** The production unit's slot and the node's metric owner.
//! - **Must not know.** What a sender waits for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::{metrics::CountedSends, runtime::test_fixtures::named};

#[cfg(any(feature = "testing", feature = "shuttle"))]
impl Runtime {
    /// How many senders of `relay` wait on this node now.
    pub(in crate::runtime) fn waiting_relay_senders(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) -> u64 {
        let mut waiting = 0;
        for waits in self.describe_relay_waits(domain, relay) {
            waiting += waits.waiting;
        }
        waiting
    }
}

#[test]
fn a_unit_keeps_its_series_until_the_relay_ends_and_finds_them_anew_afterwards() {
    let runtime = Runtime::default();
    let domain = named("default");
    let relay = named("orders");
    let resolve = || runtime.resolve_relay_unit_waits(&domain, &relay, Unit::SINGLE);
    let exists = || {
        !runtime
            .inner
            .metrics
            .relay_unit_waits(&domain, &relay)
            .is_empty()
    };
    let unit = UnitWaits::new();
    let now = Instant::now();
    assert!(
        !unit.count_free(now),
        "nobody counted in this execution yet"
    );

    let found = resolve();
    unit.keep(&found);
    assert!(unit.count_free(now));
    let kept = unit.series().expect("the unit keeps what a sender found");
    assert!(StdArc::ptr_eq(&kept, &found));
    unit.begin();
    assert!(
        unit.count_free(now),
        "a change that goes on running the relay keeps its series"
    );
    drop(kept);

    unit.end();
    unit.keep(&found);
    assert!(
        unit.series().is_none(),
        "a sender that hears of the end too late gives the unit nothing back"
    );
    assert!(!unit.count_free(now));
    drop(found);
    assert!(!exists(), "the series of a relay that ended are gone");

    unit.begin();
    let next = resolve();
    unit.keep(&next);
    assert!(unit.series().is_some());
    assert_eq!(next.counted(), CountedSends::default());
}
