//! When a paced ingestor polls next: the cadence its loop waits on, the deferral a server's
//! back-off hint asks of the next poll, the wait before a failed resume is retried, and the wait
//! of a resume for what its host announces.
//!
//! Layer: data plane.
//!
//! - **Owns.** The cadence a paced loop takes its beats from, deferring the poll after one whose
//!   answer stated a back-off hint to the hinted instant by at most one beat, the retry wait after
//!   a failed resume, and the wait of a waiting resume for the announcement it registered for, each
//!   of which a shutdown or a quiesce change ends at once.
//! - **Depends on.** The domain clock's cadence, the connector contract's back-off hint and the
//!   paced loop's host services.
//! - **Must not know.** A connector driver, how a transport states a hint, or what the paced loop
//!   does with the poll it runs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained cadence selects each paced ingestor poll"
    )
)]
pub(super) trait PacedIngestorCadence: Send + 'static {
    async fn next(&mut self, cancellation: &CancellationToken) -> DomainClockWaitResult<Timestamp>;
}

#[async_trait]
impl PacedIngestorCadence for DomainCadence {
    async fn next(&mut self, cancellation: &CancellationToken) -> DomainClockWaitResult<Timestamp> {
        let occurrence = DomainCadence::next(self, cancellation).await?;
        Ok(occurrence.due_at())
    }
}

/// What the wait of a poll its predecessor's answer asked to defer ended with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeferredPoll {
    /// Poll the beat due at this instant.
    Poll(Timestamp),
    Restart,
    Stop,
}

/// The instant a failed poll's answer asked the next poll to wait for: the wait its back-off hint
/// names, from now. A failure without a hint, and a wait no instant represents, defer nothing.
pub(super) fn paced_poll_deferral(hint: Option<BackoffHint>) -> Option<Instant> {
    let hint = hint?;
    Instant::now().checked_add(hint.delay())
}

/// Defers the poll of the beat due at `due_at` to `until`, the physical instant the failed poll
/// before it was asked to wait for, by at most one beat: when the cadence's next beat comes first,
/// the deferred beat is dropped and that next beat is polled instead. A poll with no such instant,
/// or one that has already passed, is not deferred at all. The deferred poll keeps its own beat as
/// its scheduled instant.
pub(super) async fn defer_paced_poll<H, D>(
    host: &mut H,
    cadence: &mut D,
    cancellation: &CancellationToken,
    shutdown: &mut watch::Receiver<bool>,
    until: Option<Instant>,
    due_at: Timestamp,
) -> DeferredPoll
where
    H: PacedIngestorLoopServices,
    D: PacedIngestorCadence,
{
    let Some(until) = until else {
        return DeferredPoll::Poll(due_at);
    };
    let remaining = until.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return DeferredPoll::Poll(due_at);
    }
    nervix_primitives::select! {
        changed = shutdown.changed() => {
            if changed.is_err() || *shutdown.borrow() {
                DeferredPoll::Stop
            } else {
                DeferredPoll::Restart
            }
        }
        _ = host.wait_for_quiesce_change() => DeferredPoll::Restart,
        () = nervix_primitives::declare_timer!(pacing, "Defer the next paced poll", sleep(remaining)) => DeferredPoll::Poll(due_at),
        next = cadence.next(cancellation) => match next {
            Ok(next) => DeferredPoll::Poll(next),
            Err(error) => {
                host.report_error(format!("could not advance ingestor cadence: {error:#}"));
                DeferredPoll::Stop
            }
        },
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::timer(
        caller,
        reason = "The paced ingestor caller supplies why it will resume or retry"
    )
)]
pub(super) async fn wait_for_paced_retry<H>(
    host: &mut H,
    shutdown: &mut watch::Receiver<bool>,
    delay: Duration,
) -> bool
where
    H: IngestorLoopServices,
{
    nervix_primitives::select! {
        changed = shutdown.changed() => !(changed.is_err() || *shutdown.borrow()),
        _ = host.wait_for_quiesce_change() => true,
        _ = sleep(delay) => true,
    }
}

/// Waits until the announcement a waiting resume registered for arrives, a quiesce change or the
/// stop, and answers whether the ingestor keeps running. No timer ends it.
pub(super) async fn wait_for_paced_announcement<H>(
    host: &mut H,
    shutdown: &mut watch::Receiver<bool>,
    until: HostAnnouncement,
) -> bool
where
    H: IngestorLoopServices,
{
    nervix_primitives::select! {
        changed = shutdown.changed() => !(changed.is_err() || *shutdown.borrow()),
        _ = host.wait_for_quiesce_change() => true,
        () = until.arrived() => true,
    }
}
