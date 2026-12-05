//! One expectation cannot hide two policy choices.
use std::time::Duration;

pub fn two() -> (Vec<u8>, Duration) {
    #[cfg_attr(nervix_lint, expect(nervix::hidden_tunable, reason = "two unrelated values"))]
    let pair = (Vec::with_capacity(4), Duration::from_secs(1));
    pair
}

/// One expectation cannot hide two ratios either.
pub fn two_ratios(lease: Duration) -> (Duration, Duration) {
    #[cfg_attr(nervix_lint, expect(nervix::hidden_tunable, reason = "two unrelated ratios"))]
    let pair = (lease / 2, lease * 3);
    pair
}
