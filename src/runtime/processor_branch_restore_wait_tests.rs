//! What a handed-over restore waits for after a failed attempt.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that a handed-over restore whose lifecycle has not arrived waits for the
//!   node's next lifecycle installation with no timer, including one installed while the failed
//!   attempt still runs.
//! - **Depends on.** The window fixture of the processor restore tests and the production restore
//!   attempt.
//! - **Must not know.** How a lifecycle travels between nodes or how the state store writes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// A handed-over restore whose lifecycle has not arrived waits for it with no timer: nothing else
/// makes its next attempt due, and a lifecycle this node installs while the failed attempt still
/// runs makes it due at once.
#[nervix_primitives::test]
async fn a_handed_over_restore_continues_once_a_lifecycle_is_installed() {
    use futures_util::FutureExt as _;

    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    let mut instances =
        ProcessorParts::over_test_partition(&runtime, &domain, &fixture.template.owner);
    let mut last_persisted_lru_lsm = 0;
    let mut restore = PendingProcessorBranchRestore::new(vec![ProcessorBranchHandoff {
        key: string_branch_key("tenant", "alpha"),
        restored_at: Timestamp::from_unix_nanos(2_000),
        incarnation: 6,
        wasm_generation: None,
        claimed_in: None,
        claimed_copy: None,
        pending_materialized: VecDeque::new(),
    }]);

    let mut attempt = restore.begin(&context, &fixture.template);
    while let AttemptProgress::Waiting = attempt.run_until_waiting().await {
        attempt.until_no_longer_waiting().await;
    }
    let unavailable = restore
        .finish(
            attempt,
            &context,
            &fixture.template,
            &mut instances,
            &mut last_persisted_lru_lsm,
        )
        .expect_err("handed-over branches need the lifecycle they belong to");
    assert!(matches!(
        unavailable.current_context(),
        ProcessorBranchTaskError::HandedOffLifecycleUnavailable
    ));
    assert!(
        restore.until_due().now_or_never().is_none(),
        "nothing but a lifecycle's installation makes the next attempt due"
    );

    let mut attempt = restore.begin(&context, &fixture.template);
    // The lifecycle arrives after the attempt read the node's lifecycles and before it ends.
    runtime.announce_branch_lifecycles();
    while let AttemptProgress::Waiting = attempt.run_until_waiting().await {
        attempt.until_no_longer_waiting().await;
    }
    let unavailable = restore
        .finish(
            attempt,
            &context,
            &fixture.template,
            &mut instances,
            &mut last_persisted_lru_lsm,
        )
        .expect_err("the attempt read the node before the lifecycle arrived");
    assert!(matches!(
        unavailable.current_context(),
        ProcessorBranchTaskError::HandedOffLifecycleUnavailable
    ));
    timeout(WAIT, restore.until_due())
        .await
        .expect("a lifecycle installed while the attempt ran makes the next attempt due");
    assert!(restore.attempt_due() && !restore.has_failed());
}
