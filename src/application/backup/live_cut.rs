//! A cut that holds nothing, taken again until its domain held still.
//!
//! Layer: control plane.
//! - **Owns.** Having a domain's owners capture it for a live cut again until the domain's committed
//!   records were the same before and after their captures, within the one budget all the attempts
//!   share, and releasing what an attempt staged that a write overtook.
//! - **Depends on.** The committed records of the domain and their strict read, the capture of the
//!   domain's scheduled state owners, and the domain drain timeout.
//! - **Must not know.** What an owner stages or how it reads it, how sections travel, or how the
//!   archive is assembled.
//!
//! A live cut holds no lease, so a reset, a move, a stop or any other change of the domain can commit
//! while its owners read. An owner that applied such a change stages what it found then: an ended
//! lifetime's state, an older copy of a unit that moved away, or nothing of a relay whose rows left
//! memory. Every owner captures at least the revision the attempt began with, and nothing an owner
//! applied is newer than the strict read that ends the attempt. Equal records at both ends therefore
//! mean that each owner captured the domain as that one schedule places it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use error_stack::{Report, ResultExt as _};
use nervix_consensus::ConfigurationCapture;
use nervix_models::{CommandExecutionReference, DomainName, Timestamp};
use nervix_primitives::time::{Instant, timeout_at};
use tracing::info;

use super::{
    BackupError, CaptureHold, StateInventory,
    cut_progress::{CaptureContext, CutPhase, CutProgress},
};
use crate::application::{domain_clock::current_timestamp, session_service::SessionServiceImpl};

/// One domain as a live cut captured it: its configuration, when the cut read it, and what its
/// owners staged.
pub(super) struct LiveCapture {
    pub(super) configuration: ConfigurationCapture,
    pub(super) captured_at: Timestamp,
    pub(super) inventories: Vec<StateInventory>,
}

impl SessionServiceImpl {
    /// Captures `domain` for the live cut of `execution` while its intake goes on.
    ///
    /// The cut has no limit of its own. All its attempts share the budget a quiesced cut without
    /// `TIMEOUT` has, and a domain that changes during each of them ends the cut there.
    pub(super) async fn capture_live_domain(
        &self,
        execution: &CommandExecutionReference,
        domain: &DomainName,
    ) -> error_stack::Result<LiveCapture, BackupError> {
        let started = Instant::now();
        let deadline = started + self.inner.runtime.domain_drain_timeout();
        let mut progress = CutProgress::at(
            domain.clone(),
            CaptureContext::Coordinator {
                execution: execution.clone(),
            },
            CutPhase::ConfigurationRead,
            started,
        );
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
            progress.enter_within(CutPhase::OwnerCapture, deadline)?;
            let captured = self
                .capture_owner_state(domain, &configuration, CaptureHold::Live, deadline)
                .await;
            let inventories = match captured {
                Ok(inventories) => inventories,
                Err(error) => {
                    if Instant::now() >= deadline {
                        return Err(error.change_context(progress.timeout()));
                    }
                    return Err(error);
                }
            };
            progress.enter(CutPhase::DomainRecheck);
            let confirmed = nervix_primitives::declare_timer!(
                deadline,
                "The recheck of the domain spends the live cut's own budget",
                timeout_at(
                    deadline,
                    self.inner.consensus.confirmed_domain_records(domain)
                )
            )
            .await;
            let after = match confirmed {
                Ok(Ok(after)) => after,
                Ok(Err(error)) => {
                    // The read ends without an answer only with the leader's tenure, and the next
                    // leader takes the backup.
                    self.release_captured_sections(&inventories).await;
                    return Err(error.change_context(BackupError::CoordinatorChanged {
                        domain: domain.clone(),
                    }));
                }
                Err(_) => {
                    let timeout = progress.timeout();
                    self.release_captured_sections(&inventories).await;
                    return Err(Report::new(timeout));
                }
            };
            let Some(change) = after.changed_since(&before) else {
                progress.log_completed();
                return Ok(LiveCapture {
                    configuration,
                    captured_at,
                    inventories,
                });
            };
            if Instant::now() >= deadline {
                let timeout = progress.timeout();
                self.release_captured_sections(&inventories).await;
                return Err(Report::new(change).change_context(timeout));
            }
            info!(
                domain = %domain,
                execution = %execution,
                change = %change,
                "a live backup captures its domain again, which changed while its owners read it"
            );
            // The next attempt stages the same state again, within the same quota.
            self.release_captured_sections(&inventories).await;
            progress.start_over(CutPhase::ConfigurationRead);
        }
    }
}
