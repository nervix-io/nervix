//! The virtual UTC clock used by transport certificate tests.
//!
//! Layer: test harness outside the product layer order.
//! - **Owns.** Test clock skew relative to the simulation's configured UTC epoch.
//! - **Depends on.** The simulated host clock and Rustls' clock interface.
//! - **Must not know.** Transport policy, certificate contents or scenario outcomes.

use std::time::Duration;

use nervix_model_harness::turmoil;
use rustls::{pki_types::UnixTime, time_provider::TimeProvider};

/// How far one host's UTC clock reads from the simulation's UTC.
#[derive(Debug, Clone, Copy)]
pub(super) enum ClockSkew {
    Exact,
    Ahead(Duration),
    Behind(Duration),
}

/// The simulated UTC clock: the configured epoch plus simulated elapsed time, skewed per host.
///
/// It reads nothing outside the simulation. Outside a simulated host it has no current time, so
/// a check that reaches it there fails instead of consulting the host's wall clock.
#[derive(Debug)]
pub(super) struct SimulatedUtc {
    skew: ClockSkew,
}

impl SimulatedUtc {
    pub fn new(skew: ClockSkew) -> Self {
        Self { skew }
    }
}

impl TimeProvider for SimulatedUtc {
    fn current_time(&self) -> Option<UnixTime> {
        let since_epoch = turmoil::since_epoch()?;
        let skewed = match self.skew {
            ClockSkew::Exact => Some(since_epoch),
            ClockSkew::Ahead(offset) => since_epoch.checked_add(offset),
            ClockSkew::Behind(offset) => since_epoch.checked_sub(offset),
        }?;
        Some(UnixTime::since_unix_epoch(skewed))
    }
}
