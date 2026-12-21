//! Event sequences for the production fatal shutdown decision.
//!
//! Layer: test harness.
//! - **Owns.** Checking that reports can only increase severity and retain the first deadline.
//! - **Depends on.** The shutdown coordinator and a bounded stream of reports and ordinary stops.
//! - **Must not know.** Native process supervision or elapsed wall time.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks the fatal stop decision")
)]

use super::{FatalCause, PublicListenerKind, ServiceEnd, ShutdownDeadline};
use crate::application::shutdown::ShutdownCoordinator;

const GOSSIP: FatalCause = FatalCause::Gossip(ServiceEnd::Returned);
const LISTENER: FatalCause = FatalCause::Listener {
    service: PublicListenerKind::Console,
    end: ServiceEnd::Failed,
};
const IMMEDIATE: FatalCause = FatalCause::NodePropertyDetection;

#[test]
fn bolero_fatal_shutdown_keeps_the_first_reason_and_deadline() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(32)
        .for_each(every_event_keeps_the_first_fatal_decision);
}

fn every_event_keeps_the_first_fatal_decision(events: &[u8]) {
    let configured = ShutdownCoordinator::default();
    let mut expected_primary = None;
    let mut expected_immediate = None;
    let mut deadline: Option<ShutdownDeadline> = None;

    for event in events {
        match event % 4 {
            0 => {
                configured.request_stop();
            }
            1 => {
                expected_primary.get_or_insert(GOSSIP);
                configured.stop_after_fatal_service_failure(GOSSIP);
            }
            2 => {
                expected_primary.get_or_insert(LISTENER);
                configured.stop_after_fatal_service_failure(LISTENER);
            }
            _ => {
                expected_primary.get_or_insert(IMMEDIATE);
                expected_immediate.get_or_insert(IMMEDIATE);
                configured.require_immediate_fatal_exit(IMMEDIATE);
            }
        }

        let actual = configured.fatal_report();
        assert_eq!(actual.map(|report| report.primary), expected_primary);
        assert_eq!(
            actual.and_then(|report| report.immediate),
            expected_immediate
        );
        if let Some(report) = actual {
            let first = deadline.get_or_insert(report.deadline);
            assert_eq!(report.deadline, *first);
        }
    }
}
