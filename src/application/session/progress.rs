//! Progress reports for the requests a session still serves.
//!
//! Layer: edges.
//!
//! - **Owns.** Sending every in-flight request that asked for progress a `RequestProgress` reply
//!   at its interval, from when the session takes the request until it queues its terminal reply,
//!   and one more as soon as the request's command begins to wait. A report names the operation
//!   the command waits with.
//! - **Depends on.** The session's in-flight requests, its outbound queue, the applied records of
//!   waiting operations and the operations this node runs itself.
//! - **Must not know.** What a request does, how long it takes or which lane serves it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use nervix_client_wire::{RequestProgress, WaitingOperation};
use nervix_primitives::{
    sync::{Arc, watch},
    time::{Instant, sleep_until},
};

use super::{ReportedRequest, SessionShared};
use crate::application::domain_sync::RunningOperations;

/// The operation the request's command waits with: one this node has applied, or one it runs itself.
fn waiting_operation(
    observer: &nervix_consensus::Observer,
    running: &watch::Receiver<RunningOperations>,
    request: &ReportedRequest,
) -> Option<WaitingOperation> {
    let command = request.command.as_ref()?;
    let waiting = match observer.waiting_operation(command) {
        Some(applied) => applied,
        None => running.borrow().get(command)?.clone(),
    };
    Some(WaitingOperation::from(waiting))
}

/// Reports every in-flight request that asked for progress at its interval until the session
/// ends. A report that the session queues just before a request's terminal reply can reach the
/// client after that reply, which the protocol tells the client to ignore.
pub(super) async fn run_request_progress(shared: Arc<SessionShared>) {
    let observer = shared.service.inner.consensus.observer();
    let mut applied = observer.subscribe_applied();
    let mut running = shared.service.inner.domain_syncs.subscribe();
    loop {
        nervix_primitives::task::consume_budget().await;
        // Registering for the next registration before reading the schedules makes a request
        // registered after the read wake this loop, so its first report is never missed.
        let changed = shared.progress_changed.notified();
        let mut changed = std::pin::pin!(changed);
        changed.as_mut().enable();
        let due = shared.take_due_progress(Instant::now());
        #[cfg(feature = "testing")]
        let due = shared.withhold_faulted_progress(due);
        // Taking the applied revision and the running operations before reading what waits makes a
        // wait that begins after the read wake this loop, so it is reported at once.
        applied.borrow_and_update();
        running.borrow_and_update();
        let unreported = shared.unreported_commands();
        let watches_waits = !unreported.is_empty();
        let mut reports = Vec::with_capacity(due.requests.len());
        let mut reported = BTreeSet::new();
        for request in due.requests {
            let waiting = waiting_operation(&observer, &running, &request);
            reported.insert(request.request_id);
            reports.push((request.request_id, waiting));
        }
        #[cfg(feature = "testing")]
        let unreported = if shared.progress_is_withheld() {
            Vec::new()
        } else {
            unreported
        };
        for request in unreported {
            if reported.contains(&request.request_id) {
                continue;
            }
            if let Some(waiting) = waiting_operation(&observer, &running, &request) {
                reports.push((request.request_id, Some(waiting)));
            }
        }
        for (request_id, waiting) in reports {
            nervix_primitives::task::consume_budget().await;
            if waiting.is_some() {
                shared.mark_wait_reported(request_id);
            }
            let report = RequestProgress {
                request_id,
                waiting,
            };
            let frame = report
                .encode(shared.limits())
                .assured("a progress report is far smaller than the smallest session frame limit");
            if shared.send_frame(frame).await.is_err() {
                return;
            }
        }
        let next_due = async {
            match due.next {
                Some(next) => {
                    nervix_primitives::declare_timer!(
                        silence,
                        "Progress heartbeat each request asked for; waits and registrations are \
                         already events",
                        sleep_until(next)
                    )
                    .await
                }
                None => std::future::pending::<()>().await,
            }
        };
        let wait_may_begin = async {
            if !watches_waits {
                return std::future::pending::<()>().await;
            }
            let changed = nervix_primitives::select! {
                changed = applied.changed() => changed,
                changed = running.changed() => changed,
            };
            if changed.is_err() {
                std::future::pending::<()>().await;
            }
        };
        nervix_primitives::select! {
            () = shared.ended() => return,
            () = wait_may_begin => {},
            () = changed => {},
            () = next_due => {},
        }
    }
}
