//! The continuations a `SHOW ... STATE` read opens and issues, sealed with the cluster's secret.
//!
//! Layer: control plane.
//! - **Owns.** Opening the continuation a read resumes from and sealing the one it issues, with the
//!   refusal each failure answers.
//! - **Depends on.** The continuation codec, this node's continuation seal and the consensus
//!   continuation secret.
//! - **Must not know.** The token's layout, key derivation or how a read is planned or answered.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use nervix_consensus::ContinuationSecret;
use nervix_models::StateInspectionRejection;
use serde::{Serialize, de::DeserializeOwned};

use super::inspection_pages::inspection_refusal;
use crate::{
    application::session_service::SessionServiceImpl, state_inspection_cursor::ContinuationScope,
};

impl SessionServiceImpl {
    /// The cursor `token` resumes `scope` from. A token that does not open for this read under the
    /// cluster's current secret, or any token while the cluster has no secret, is stale.
    pub(super) fn open_continuation<T: DeserializeOwned>(
        &self,
        secret: Option<&ContinuationSecret>,
        scope: &ContinuationScope,
        token: &str,
        limit: usize,
    ) -> Result<T, StateInspectionRejection> {
        let Some(secret) = secret else {
            // No token was ever sealed under a secret this cluster does not hold.
            return Err(StateInspectionRejection::StaleContinuation);
        };
        scope
            .open(secret, token, limit)
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::StaleContinuation))
    }

    /// `cursor` sealed for `scope` as a continuation within `limit` bytes. A read that leaves state
    /// unread before the new cluster's leader committed its secret is not ready yet.
    pub(super) async fn seal_continuation(
        &self,
        secret: Option<&ContinuationSecret>,
        scope: &ContinuationScope,
        cursor: &impl Serialize,
        limit: usize,
    ) -> Result<String, StateInspectionRejection> {
        let Some(secret) = secret else {
            return Err(StateInspectionRejection::NotReady);
        };
        self.inner
            .continuations
            .seal(secret, scope, cursor, limit)
            .await
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::ReplyTooLarge))
    }
}
