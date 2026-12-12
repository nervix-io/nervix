//! Arithmetic on durations that takes no ratio of one, and ratios a declared owner states.
use std::time::Duration;

use nervix_lint_fixtures::settings::SettingDefinition;

/// A setting's own default states its derivation beside its definition.
pub struct ProbeTimeout;
impl SettingDefinition for ProbeTimeout {
    type Value = Duration;
    fn default_value() -> Duration {
        Duration::from_secs(10) / 2
    }
}

/// A fixed constant's initializer is part of that one contract.
#[cfg_attr(nervix_lint, nervix::constant(fixed, reason = "the fixture protocol halves its frame period by contract"))]
pub const HALF_FRAME: Duration = match Duration::from_secs(1).checked_div(2) {
    Some(half) => half,
    None => Duration::ZERO,
};

/// A factor computed from typed input is a derivation, not a chosen number.
pub fn per_unit(timeout: Duration, units: u32) -> Option<Duration> {
    timeout.checked_div(units)
}

pub fn spread(timeout: Duration, workers: u32) -> Duration {
    timeout / workers
}

/// Sums and differences of durations scale nothing.
pub fn total(first: Duration, second: Duration) -> Duration {
    first + second - Duration::ZERO
}

/// Arithmetic that produces no duration takes no ratio of one.
pub fn seconds(timeout: Duration) -> f64 {
    timeout.as_secs_f64() / 2.0
}

pub fn halves(timeout: Duration) -> u64 {
    timeout.as_secs() / 2
}

/// A duration divided by a duration is a number, not a duration.
pub fn share(part: Duration, whole: Duration) -> f64 {
    part.div_duration_f64(whole)
}

/// The same method names on an owner that is not a duration scale nothing.
pub struct Counter(u32);
impl Counter {
    pub fn checked_div(&self, by: u32) -> Option<u32> {
        self.0.checked_div(by)
    }
}
pub fn counted(counter: &Counter) -> Option<u32> {
    counter.checked_div(2)
}

/// Integer arithmetic is not a duration.
pub fn batches(rows: usize) -> usize {
    rows / 2 * 3
}
