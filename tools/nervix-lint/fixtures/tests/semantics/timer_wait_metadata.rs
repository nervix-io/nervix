//! The caller classifies this helper's clock across a metadata boundary.

#[cfg_attr(nervix_lint, nervix::timer(caller, reason = "The caller owns the purpose of the supplied delay"))]
pub async fn delay(duration: std::time::Duration) {
    nervix_lint_fixtures::time::sleep(duration).await;
}
