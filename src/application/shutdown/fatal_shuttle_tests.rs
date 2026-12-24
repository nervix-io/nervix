//! Racing ordinary stop requests and fatal reports against the production shutdown owner.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that the first fatal deadline survives concurrent escalation.
//! - **Depends on.** The real shutdown coordinator and the model's threads.
//! - **Must not know.** Native deadlines, diagnostics or the exit code.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "explores fatal shutdown interleavings")
)]

use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::task;

use super::{FatalCause, ServiceEnd};
use crate::application::shutdown::ShutdownCoordinator;

#[test]
fn shuttle_a_fatal_escalation_racing_a_signal_keeps_the_first_deadline() {
    check_random(competing_stop_reports, 256);
    check_pct(competing_stop_reports, 256, 3);
}

fn competing_stop_reports() {
    shuttle::future::block_on(async {
        let node = ShutdownCoordinator::default();
        let failure = FatalCause::Gossip(ServiceEnd::Returned);
        let hard_failure = FatalCause::NodePropertyDetection;

        let signal = {
            let node = node.clone();
            task::spawn(async move {
                node.request_stop();
            })
        };
        let graceful = {
            let node = node.clone();
            task::spawn(async move {
                node.stop_after_fatal_service_failure(failure);
                node.fatal_report()
                    .expect("the fatal decision is already recorded")
            })
        };
        let urgent = {
            let node = node.clone();
            task::spawn(async move { node.require_immediate_fatal_exit(hard_failure) })
        };

        signal.await.expect("the signal was handled");
        let observed = graceful.await.expect("the service failure was handled");
        urgent.await.expect("the immediate failure was handled");
        let final_report = node
            .fatal_report()
            .expect("the node keeps its fatal decision");
        assert_eq!(final_report.deadline, observed.deadline);
        assert_eq!(final_report.primary, observed.primary);
        assert_eq!(final_report.immediate, Some(hard_failure));
        assert!(node.request().is_some());
    });
}
