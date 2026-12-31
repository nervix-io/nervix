//! Submitting a session's authenticated command to the command service.
//!
//! Layer: edges.
//! - **Owns.** The session entry point that passes a command's authentication and cancellation
//!   along and delivers its typed result.
//! - **Depends on.** The command service, admission decision and session subscription state.
//! - **Must not know.** How transports frame replies or how a command changes a graph.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the session command entry point")
)]

use nervix_client_wire::CommandRequest;
use nervix_models::CredentialRevision;

use super::SessionServiceImpl;
use crate::application::{
    command_result::{CommandRecordOutput, CommandResponse},
    session::admission::{CancelledBeforeAdmission, RequestAdmission},
    subscription::SessionSubscriptions,
};

impl SessionServiceImpl {
    /// Serves one command request of a session, from its text to its typed result.
    ///
    /// `admission` is decided immediately before the command's first effect: a request cancelled
    /// before that point returns [`CancelledBeforeAdmission`] having changed nothing.
    pub(in crate::application) async fn process_command(
        &self,
        req: CommandRequest,
        subscriptions: &mut SessionSubscriptions,
        admission: &RequestAdmission,
        authenticated_at: Option<CredentialRevision>,
        output: &mut CommandRecordOutput<'_>,
    ) -> Result<CommandResponse, CancelledBeforeAdmission> {
        let response = Box::pin(self.process_command_with_reference(
            req,
            subscriptions,
            admission,
            authenticated_at,
            output,
        ))
        .await?;
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_command_response_delivery_if_armed(self.inner.consensus.local_node_id())
            .await;
        Ok(response)
    }
}
