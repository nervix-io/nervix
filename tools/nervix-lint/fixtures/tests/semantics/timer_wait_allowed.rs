//! Only the resolved clocks require declarations.

use std::time::Duration;

use nervix_lint_fixtures::{declare_timer, select, time};

struct FakeTimer;

impl FakeTimer {
    fn sleep(&self, _: Duration) {}
    fn timeout(&self, _: Duration) {}
}

pub async fn allowed(delay: Duration, timer_delay: Duration) {
    let unrelated = FakeTimer;
    unrelated.sleep(delay);
    unrelated.timeout(delay);
    let _clock_read = time::Instant::now();
    let _duration_only = delay;
    #[cfg_attr(
        nervix_lint,
        nervix::timer(pacing, reason = "The timer spaces the fixture's two operations")
    )]
    let spaced = time::sleep(delay);
    select! {
        _ = spaced => {}
        _ = declare_timer!(deadline, "Ends the fixture at its budget", time::sleep(timer_delay)) => {}
    }
    declare_timer!(retry, "Retries a failure the fixture cannot announce", setting = "fixture-retry" => time::sleep(delay)).await;
}
