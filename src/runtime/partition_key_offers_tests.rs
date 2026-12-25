//! When a unit offers the keys it holds.

use std::time::Duration;

use super::{IdleKeys, Timestamp};

const TTL: Duration = Duration::from_secs(10);

fn at(seconds: i64) -> Timestamp {
    Timestamp::from_unix_nanos(seconds * 1_000_000_000)
}

/// A key nobody uses expires where it lies: the unit offers nothing within one `TTL` of its first
/// scan, nor after the scan that finds the `TTL` over, because the idle keys leave until the next.
#[test]
fn a_unit_offers_only_after_its_idle_keys_had_the_time_to_expire() {
    let mut idle = IdleKeys::Expiring { since: None };
    assert!(!idle.scanned(at(100), Some(TTL)));
    assert!(!idle.scanned(at(109), Some(TTL)));
    assert!(!idle.scanned(at(110), Some(TTL)));
    assert!(idle.scanned(at(111), Some(TTL)));
    assert!(idle.scanned(at(112), Some(TTL)));
}

/// Time that ran backwards since the first scan proves no key idle.
#[test]
fn a_clock_behind_the_first_scan_delays_the_offers() {
    let mut idle = IdleKeys::Expiring { since: None };
    assert!(!idle.scanned(at(100), Some(TTL)));
    assert!(!idle.scanned(at(50), Some(TTL)));
    assert!(!idle.scanned(at(70), Some(TTL)));
    assert!(!idle.scanned(at(110), Some(TTL)));
    assert!(idle.scanned(at(111), Some(TTL)));
}
