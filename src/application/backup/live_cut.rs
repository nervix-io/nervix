//! A cut that holds nothing, taken again until its domain held still.
//!
//! Layer: control plane.
//! - **Owns.** Having a domain's owners capture it for a live cut again until the domain's committed
//!   records were the same before and after their captures, within the one budget all the attempts
//!   share, judging an owner's failure by the same comparison, releasing what an attempt staged
//!   before the next one, and that a count of the domain needs its owners' answers alone.
//! - **Depends on.** The committed records of the domain and their strict read, the capture of the
//!   domain's scheduled state owners, and the domain drain timeout.
//! - **Must not know.** What an owner stages or how it reads it, how sections travel, or how the
//!   archive is assembled.
//!
//! A live cut holds no lease, so a reset, a move, a stop or any other change of the domain can commit
//! while its owners read. An owner that applied such a change stages what it found then: an ended
//! lifetime's state, an older copy of a unit that moved away, or nothing of a relay whose rows left
//! memory; or it fails, because the task or partition it asks is gone. Every owner captures at least
//! the revision the attempt began with, and nothing an owner applied is newer than the strict read
//! that ends the attempt. Equal records at both ends therefore mean that each owner captured the
//! domain as that one schedule places it, or failed for a reason of its own.
//!
//! The attempts of one cut share the coordination of the backup's pass, and an owner may still work
//! on an attempt the coordinator gave up on. It keeps the share asked for at the newest revision, so
//! what comes of an earlier attempt never takes the place of a later one's.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::time::Duration;

use error_stack::Report;
use nervix_consensus::{DomainReadConflict, DomainRecords};
use nervix_models::{BackupCut, CommandExecutionReference, DomainName};
use nervix_primitives::time::{Instant, timeout_at};
use tracing::info;

use super::{
    BackupError, CaptureHold, CapturePass, CapturedDomain, OwnerCaptures,
    cut_progress::{CaptureContext, CutPhase, CutProgress},
    interconnect::{CapturePurpose, ReleasedCapture},
};
use crate::application::{domain_clock::current_timestamp, session_service::SessionServiceImpl};

/// What one attempt came to.
enum Attempt {
    /// Every owner captured its state, and the domain held still if the cut depends on it.
    Complete,
    /// The domain changed, so what its owners answered says nothing about it.
    Overtaken(DomainReadConflict),
    /// The domain held still, or this coordinator lost its place, and the cut ends here.
    Failed(Report<BackupError>),
    /// The budget ended before the attempt could be judged, after an owner's failure if one failed.
    OutOfTime(Option<Report<BackupError>>),
}

impl SessionServiceImpl {
    /// Captures `domain` for `pass` of the backup `execution` while its intake goes on.
    ///
    /// All the attempts share `budget`, and a domain that changes during each of them ends the cut
    /// there. What the last attempt staged stays with `pass`.
    pub(super) async fn capture_live_domain(
        &self,
        execution: &CommandExecutionReference,
        domain: &DomainName,
        budget: Duration,
        pass: &mut CapturePass,
    ) -> error_stack::Result<CapturedDomain, BackupError> {
        let started = Instant::now();
        let deadline = started + budget;
        let mut progress = CutProgress::at(
            domain.clone(),
            CaptureContext::Coordinator {
                execution: execution.clone(),
            },
            CutPhase::ConfigurationRead,
            started,
        );
        let mut last_change = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            // The records come first, so a write between the two reads is found as well.
            let before = self.inner.consensus.domain_records(domain);
            let Some(configuration) = self.inner.consensus.configuration_capture().await else {
                return Err(Report::new(BackupError::NoConfiguration));
            };
            if !configuration.domains.contains_key(domain) {
                return Err(Report::new(BackupError::DomainNotFound {
                    domain: domain.clone(),
                }));
            }
            let captured_at = current_timestamp();
            progress.enter(CutPhase::OwnerCapture);
            let OwnerCaptures {
                asked,
                shares,
                failure,
            } = self
                .capture_owner_state(domain, &configuration, CaptureHold::Live, deadline, pass)
                .await;
            if let Some(failure) = &failure {
                info!(
                    domain = %domain,
                    execution = %execution,
                    error = %format_args!("{failure:#}"),
                    "an owner could not capture its state for a live backup"
                );
            }
            let attempt = match (pass.purpose, failure) {
                // A count sizes the room of a cut still to come, which a state that changed
                // meanwhile does as well as any.
                (CapturePurpose::Measure, None) => Attempt::Complete,
                (CapturePurpose::Measure | CapturePurpose::Stage, failure) => {
                    progress.enter(CutPhase::DomainRecheck);
                    self.judge_live_attempt(domain, &before, failure, deadline)
                        .await
                }
            };
            match attempt {
                Attempt::Complete => {
                    progress.log_completed();
                    return Ok(CapturedDomain {
                        capture: configuration,
                        cut: BackupCut::Live,
                        captured_at,
                        shares,
                    });
                }
                Attempt::Overtaken(change) if Instant::now() < deadline => {
                    info!(
                        domain = %domain,
                        execution = %execution,
                        change = %change,
                        "a live backup captures its domain again, which changed while its owners \
                         read it"
                    );
                    // The next attempt stages the same state again, within the same room.
                    let released = ReleasedCapture::Domain(domain.clone());
                    self.release_captures(pass, asked, released).await;
                    progress.start_over(CutPhase::ConfigurationRead);
                    last_change = Some(change);
                }
                Attempt::Overtaken(change) => {
                    return Err(Report::new(change).change_context(progress.timeout()));
                }
                Attempt::Failed(failure) => return Err(failure),
                Attempt::OutOfTime(failure) => {
                    let timeout = progress.timeout();
                    // An attempt that began late ran out of time because of the change before it.
                    return Err(match (last_change, failure) {
                        (Some(change), _) => Report::new(change).change_context(timeout),
                        (None, Some(failure)) => failure.change_context(timeout),
                        (None, None) => Report::new(timeout),
                    });
                }
            }
        }
    }

    /// Judges the attempt whose owners answered with `failure`, or in full without one, by whether
    /// the committed records of `domain` still are what they were `before` it.
    async fn judge_live_attempt(
        &self,
        domain: &DomainName,
        before: &DomainRecords,
        failure: Option<Report<BackupError>>,
        deadline: Instant,
    ) -> Attempt {
        let confirmed = nervix_primitives::declare_timer!(
            deadline,
            "The recheck of the domain spends the live cut's own budget",
            timeout_at(
                deadline,
                self.inner.consensus.confirmed_domain_records(domain)
            )
        )
        .await;
        match confirmed {
            Ok(Ok(after)) => match (after.changed_since(before), failure) {
                (Some(change), _) => Attempt::Overtaken(change),
                (None, Some(failure)) => Attempt::Failed(failure),
                (None, None) => Attempt::Complete,
            },
            // The read fails only once this leader's tenure or its node ends, and the next leader
            // takes the backup.
            Ok(Err(error)) => {
                Attempt::Failed(error.change_context(BackupError::CoordinatorChanged {
                    domain: domain.clone(),
                }))
            }
            // Nothing can be confirmed any more. What this node applied can still name a change.
            Err(_) => match self
                .inner
                .consensus
                .domain_records(domain)
                .changed_since(before)
            {
                Some(change) => Attempt::Overtaken(change),
                None => Attempt::OutOfTime(failure),
            },
        }
    }
}
