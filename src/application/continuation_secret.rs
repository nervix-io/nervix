//! The cluster's continuation secret on the control plane: committing the first one when a leader
//! finds none, and replacing it with `ROTATE CONTINUATION SECRET`.
//!
//! Layer: control plane.
//! - **Owns.** The leader maintenance step that commits a missing secret, and the rotation command,
//!   which rotates once under its execution reference, with its wait for every live node to adopt
//!   the new secret.
//! - **Depends on.** The consensus proposer's secret operations, the leader's maintenance pass and
//!   the completion barrier.
//! - **Must not know.** The secret's bytes, key derivation, or how a continuation is sealed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::num::NonZeroU64;

use nervix_models::CommandExecutionReference;
use tracing::warn;

use super::{
    command_result::CommandResult,
    maintenance::{LeaderPass, LeaderWork, StepFailure},
    model_mutation::{command_error, command_ok},
    session_service::SessionServiceImpl,
};

impl SessionServiceImpl {
    /// Commits fresh secret bytes as the cluster's continuation secret when the committed state
    /// holds none, as a newly formed cluster's does. The first secret committed wins, so a pass
    /// that finds one installed starts nothing.
    pub(in crate::application) fn seed_continuation_secret(&self, pass: &mut LeaderPass<'_>) {
        let work = LeaderWork::ContinuationSecret;
        if self.inner.consensus.continuation_secret().is_some() || !pass.may_start(&work) {
            return;
        }
        let consensus = self.inner.consensus.clone();
        pass.spawn(self, work, async move {
            match consensus.install_continuation_secret().await {
                Ok(()) => None,
                Err(error) => {
                    warn!(
                        error = %format_args!("{error:#}"),
                        "failed to commit the cluster's first continuation secret"
                    );
                    Some(StepFailure::of_report(&error))
                }
            }
        });
    }

    /// `ROTATE CONTINUATION SECRET`, admitted under `reference`: replaces the secret under its
    /// next generation and answers once every live node applied it, so a continuation sealed before
    /// is refused through any node. An execution that already `rotated` the secret, which a leader
    /// resumes after a leader change, only waits for that generation and never rotates again.
    pub(in crate::application) async fn rotate_continuation_secret(
        &self,
        reference: &CommandExecutionReference,
        rotated: Option<NonZeroU64>,
    ) -> CommandResult {
        if rotated.is_none()
            && let Err(error) = self
                .inner
                .consensus
                .rotate_continuation_secret(reference.clone())
                .await
        {
            return self
                .consensus_report_response(
                    &error,
                    "failed to rotate the continuation secret".to_owned(),
                )
                .await;
        }
        match self.wait_for_authoritative_visibility().await {
            Ok(()) => command_ok("continuation secret rotated".to_owned()),
            Err(error) => command_error(format!(
                "continuation secret rotated, but not every live node confirmed it: {error:#}"
            )),
        }
    }
}
