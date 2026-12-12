//! A browser timeout can carry the same contract as a native timeout.

pub fn marked(window: &nervix_lint_fixtures::web_sys::Window, delay_ms: i32) {
    #[cfg_attr(nervix_lint, nervix::timer(measurement, reason = "Sets the time of the next browser sample"))]
    let _timer = window.set_timeout_with_str_and_timeout_and_unused_0("", delay_ms);
}
