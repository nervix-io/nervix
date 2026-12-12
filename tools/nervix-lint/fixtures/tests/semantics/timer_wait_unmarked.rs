//! The same timer is resolved through direct calls, re-exports and function references.

use std::time::Duration;

mod timers {
    pub use nervix_lint_fixtures::time::sleep as exported_sleep;
}

use timers::{exported_sleep as pause};

macro_rules! wait {
    ($duration:expr) => {
        nervix_lint_fixtures::time::sleep($duration).await
    };
}

pub async fn wait_without_a_kind(delay: Duration) {
    nervix_lint_fixtures::time::sleep(delay).await;
    pause(delay).await;
    (|| timers::exported_sleep(delay))().await;
    wait!(delay);
    nervix_lint_fixtures::select! {
        _ = pause(delay) => {}
    }
    let local = pause;
    local(delay).await;
}

pub async fn pass_a_timer_to_a_callback(delay: Duration) {
    call(timers::exported_sleep, delay).await;
}

async fn call<Wait, Future>(wait: Wait, delay: Duration)
where
    Wait: FnOnce(Duration) -> Future,
    Future: std::future::Future<Output = ()>,
{
    wait(delay).await;
}
