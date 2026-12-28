//! A handed-over restore racing the installation of the lifecycle it waits for, explored under
//! Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The register-before-read invariant of the restore's lifecycle wait: in every
//!   interleaving of an installation with a running attempt, the attempt reads the installed
//!   lifecycle or waits for an announcement still to come.
//! - **Depends on.** The production restore attempt's subscription and the server Shuttle runner.
//! - **Must not know.** How a lifecycle is stored or travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::{
    sync::atomic::{AtomicBool, Ordering},
    task,
};

use super::*;

/// A handed-over restore whose lifecycle is installed while its attempt runs. The installer
/// makes the lifecycle readable and then announces it; the attempt subscribes before it reads
/// the node's lifecycles. In every interleaving the attempt either reads the installed
/// lifecycle, or fails and waits for an announcement the installation has still to make, so the
/// restore never waits for what already arrived.
fn a_lifecycle_installed_beside_a_running_attempt() {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let installed = Arc::new(AtomicBool::new(false));
        let installer = task::spawn({
            let runtime = runtime.clone();
            let installed = installed.clone();
            async move {
                installed.store(true, Ordering::SeqCst);
                runtime.announce_branch_lifecycles();
            }
        });
        let mut restore = PendingProcessorBranchRestore::new(vec![ProcessorBranchHandoff {
            key: string_branch_key("tenant", "alpha"),
            restored_at: Timestamp::from_unix_nanos(2_000),
            incarnation: 6,
            wasm_generation: None,
            claimed_in: None,
            claimed_copy: None,
            pending_materialized: VecDeque::new(),
        }]);
        loop {
            restore.subscribe(&runtime);
            // The attempt reads the node's lifecycles once it subscribed.
            if installed.load(Ordering::SeqCst) {
                break;
            }
            restore.failed(&Report::new(
                ProcessorBranchTaskError::HandedOffLifecycleUnavailable,
            ));
            assert!(
                !restore.has_failed(),
                "a lifecycle that has not arrived is waited for"
            );
            restore.until_due().await;
            assert!(restore.attempt_due());
        }
        installer
            .await
            .assured("Shuttle fails the whole execution when a model task panics");
    });
}

#[test]
fn shuttle_a_handed_over_restore_waits_for_a_lifecycle_installed_beside_its_attempt() {
    check_interleavings(a_lifecycle_installed_beside_a_running_attempt);
}
