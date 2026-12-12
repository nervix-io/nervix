//! A retired wait cannot retain its expectation.

pub fn unfulfilled(delay: std::time::Duration) {
    #[cfg_attr(nervix_lint, expect(nervix::undeclared_timer, reason = "The wait was removed. https://app.clickup.com/t/86bd9gmrq"))]
    let _duration_without_a_wait = delay;
}
