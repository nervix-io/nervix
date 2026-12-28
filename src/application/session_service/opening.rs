//! The limits and pacing a Nervix node announces when a session opens.
//!
//! Layer: edges.
//!
//! - **Owns.** The settings and credential revision carried in an authenticated session opening.
//! - **Depends on.** The session service's resolved settings and applied cluster parameters.
//! - **Must not know.** How the caller signed in or how the transport frames the opening.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the authenticated session opening values")
)]

use meticulous::ResultExt as _;
use nervix_client_wire::{SessionLimits, SessionOpened, SessionPacing};
use nervix_models::{CredentialRevision, Setting};

use super::SessionServiceImpl;

impl SessionServiceImpl {
    pub(in crate::application) fn session_limits(&self) -> SessionLimits {
        self.inner.session_limits
    }

    /// What a console WebSocket's opening announces: the session's limits, and how this node
    /// paces the session and the web console it serves. The cluster's command retry validity is
    /// announced once this node has applied the committed cluster parameters.
    pub(in crate::application) fn session_opening(
        &self,
        credential_revision: CredentialRevision,
    ) -> SessionOpened {
        let operational = &self.inner.operational;
        let snapshot_interval = Setting::new(operational.session.snapshot_interval(), &())
            .assured("the node's resolved snapshot interval passed its definition's validation");
        let command_retry_validity = self.inner.consensus.cluster_parameters().map(|applied| {
            Setting::new(applied.values.command_retry_validity(), &())
                .assured("committed parameters passed their definitions' validation")
        });
        SessionOpened {
            limits: self.session_limits(),
            credential_revision,
            pacing: SessionPacing::new(
                snapshot_interval,
                command_retry_validity,
                operational.web_console,
            ),
        }
    }
}
