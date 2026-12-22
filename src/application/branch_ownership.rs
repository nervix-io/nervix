//! The authenticated entry to the runtime's typed partition owner requests.
//!
//! Layer: control plane.
//! - **Owns.** Registration of the interconnect request handlers.
//! - **Depends on.** The runtime's partition owner, its count of released holds, and the transport's
//!   typed requests.
//! - **Must not know.** A branch's key, eviction order or follower state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "registers the branch ownership request boundary"
    )
)]

use error_stack::ResultExt as _;
use nervix_interconnect::{
    BranchOwnershipRequest, BranchOwnershipResponse, BranchTablePageRequest,
    HandoffReleasesRequest, HandoffReleasesResponse,
};

use super::{AppError, session_service::SessionServiceImpl};

impl SessionServiceImpl {
    pub(super) fn register_branch_ownership_handler(&self) -> error_stack::Result<(), AppError> {
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<BranchOwnershipRequest, _, _>(move |context, request| {
                let service = service.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    BranchOwnershipResponse {
                        result: service
                            .inner
                            .runtime
                            .answer_branch_ownership(&peer, request)
                            .await,
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<BranchTablePageRequest, _, _>(move |_context, request| {
                let service = service.clone();
                async move { service.inner.runtime.answer_branch_table_page(request) }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        // A question that an owner resting for a planned move could not decide waits for this
        // answer at the node that asked it.
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<HandoffReleasesRequest, _, _>(move |_context, request| {
                let service = service.clone();
                async move {
                    let released = service
                        .inner
                        .runtime
                        .handoff_releases_differing_from(request.held)
                        .await;
                    HandoffReleasesResponse { released }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)
    }
}
