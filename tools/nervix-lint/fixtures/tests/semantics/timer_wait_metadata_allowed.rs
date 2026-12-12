//! The caller of a delegated helper declares its purpose.

pub async fn allowed(duration: std::time::Duration) {
    nervix_lint_fixtures::declare_timer!(
        cadence,
        "Runs the caller's declared schedule",
        callee::delay(duration)
    )
    .await;
}
