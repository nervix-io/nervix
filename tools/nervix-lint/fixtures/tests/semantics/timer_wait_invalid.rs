//! Invalid classifications and lint levels fail independently of the timer diagnostic.

use nervix_lint_fixtures::time;

#[cfg_attr(nervix_lint, nervix::timer(pacing, reason = "A whole function cannot declare a timer kind"))]
#[cfg_attr(nervix_lint, warn(nervix::undeclared_timer))]
pub async fn invalid(delay: std::time::Duration) {
    #[cfg_attr(nervix_lint, nervix::timer(pace, reason = "Unknown kind"))]
    let bad_kind = time::sleep(delay);
    #[cfg_attr(nervix_lint, nervix::timer(cadence, reason = " "))]
    let missing_reason = time::sleep(delay);
    #[cfg_attr(nervix_lint, nervix::timer(retry, reason = "No retry setting"))]
    let missing_setting = time::sleep(delay);
    #[cfg_attr(nervix_lint, nervix::timer(deadline, reason = "Expires at the agreed time"))]
    #[cfg_attr(nervix_lint, nervix::timer(pacing, reason = "Duplicates the same operation"))]
    let duplicate = time::sleep(delay);
    (bad_kind, missing_reason, missing_setting, duplicate).0.await;
}
