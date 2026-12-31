//! The authenticated entry to the runtime's typed partition owner requests.
//!
//! Layer: control plane.
//! - **Owns.** Registration of the interconnect handlers a partition's owner and its followers
//!   answer, of the one that answers when this node did what can end a wait for a planned move,
//!   and which of their refusals say that this node runs no graph.
//! - **Depends on.** The runtime's partition owner, its node's view, its counts of what can end
//!   such a wait, this node's own application progress and the transport's typed requests.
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
    BranchExchangeRefusal, BranchOwnershipRequest, BranchOwnershipResponse,
    BranchPublicationRequest, BranchPublicationResponse, BranchTablePageRequest,
    HandoffReleasesRequest, RemoteOperationFailure,
};

use super::{AppError, completion::ApplicationProgressState, session_service::SessionServiceImpl};

impl ApplicationProgressState {
    /// What this node answers in a partition's exchange that its runtime refused with `failure`.
    ///
    /// A node that could not build the committed graphs holds no partition, so its runtime finds
    /// none to answer for. The same refusal of a node that does run graphs, or is about to, is one
    /// to ask again after.
    fn branch_exchange_refusal(&self, failure: RemoteOperationFailure) -> BranchExchangeRefusal {
        if let RemoteOperationFailure::Unavailable { .. } = failure
            && self.runs_no_graph()
        {
            return BranchExchangeRefusal::RunsNoGraph;
        }
        BranchExchangeRefusal::Operation(failure)
    }

    /// What a follower answers to an owner's branch-table publication that its runtime refused
    /// with `failure`.
    ///
    /// Before this incarnation has prepared its first runtime revision, it runs no graph yet and
    /// holds no stale in-memory branch view; passing over it keeps healthy owners' activity
    /// reports from stalling on a restarting node while the owner still sends the complete table
    /// as soon as this node runs graphs.
    fn branch_publication_refusal(&self, failure: RemoteOperationFailure) -> BranchExchangeRefusal {
        if let RemoteOperationFailure::Unavailable { .. } = failure
            && !self.runs_graphs()
        {
            return BranchExchangeRefusal::RunsNoGraph;
        }
        BranchExchangeRefusal::Operation(failure)
    }
}

impl SessionServiceImpl {
    pub(super) fn register_branch_ownership_handler(&self) -> error_stack::Result<(), AppError> {
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<BranchOwnershipRequest, _, _>(move |context, request| {
                let service = service.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    let inner = &service.inner;
                    let answer = inner.runtime.answer_branch_ownership(&peer, request).await;
                    let progress = &inner.application_progress;
                    BranchOwnershipResponse {
                        result: answer.map_err(|failure| progress.branch_exchange_refusal(failure)),
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<BranchPublicationRequest, _, _>(move |context, request| {
                let service = service.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    let inner = &service.inner;
                    let answer = inner
                        .runtime
                        .answer_branch_publication(&peer, request)
                        .await;
                    let progress = &inner.application_progress;
                    BranchPublicationResponse {
                        result: answer
                            .map_err(|failure| progress.branch_publication_refusal(failure)),
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<BranchTablePageRequest, _, _>(move |_context, request| {
                let service = service.clone();
                async move {
                    let inner = &service.inner;
                    let answer = inner.runtime.answer_branch_table_page(&request);
                    let progress = &inner.application_progress;
                    BranchOwnershipResponse {
                        result: answer.map_err(|failure| progress.branch_exchange_refusal(failure)),
                    }
                }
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
                    let run = service.inner.cluster.local_incarnation();
                    service
                        .inner
                        .runtime
                        .answer_handoff_releases(run, request)
                        .await
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)
    }
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_interconnect::RemoteOperationSubject;
    use nervix_models::{
        ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, DomainName, ModelKind,
        ModelName,
    };

    use super::*;

    fn tenants() -> RemoteOperationSubject {
        RemoteOperationSubject::entity(
            &DomainName::parse("shop").assured("the fixture domain is valid"),
            ModelKind::Parametrizer,
            ModelName::parse("tenants").assured("the fixture parametrizer is valid"),
        )
    }

    fn starting_node() -> ApplicationProgressState {
        ApplicationProgressState::new(ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-1").assured("the fixture node is valid"),
            ClusterNodeIncarnation::new(7),
        ))
    }

    /// Whoever asks gives up on a node that says it runs no graph. So a node says that only once it
    /// could not build the committed graphs, and no longer once it runs some. Before and after, a
    /// partition it cannot find is one to ask again for.
    #[test]
    fn a_node_answers_that_it_runs_no_graph_only_while_it_runs_none() {
        let progress = starting_node();
        let missing = RemoteOperationFailure::unavailable(tenants());
        let ask_again = BranchExchangeRefusal::Operation(missing.clone());
        assert_eq!(progress.branch_exchange_refusal(missing.clone()), ask_again);

        progress.refuse_graphs(7);
        assert_eq!(
            progress.branch_exchange_refusal(missing.clone()),
            BranchExchangeRefusal::RunsNoGraph
        );

        progress.record_runtime_prepared(8, None);
        assert_eq!(progress.branch_exchange_refusal(missing), ask_again);
    }

    /// A follower that has not prepared its first runtime revision yet holds no graph and no
    /// branch view, so an owner's table push treats it as running no graph until it prepares a
    /// revision.
    #[test]
    fn a_starting_follower_answers_that_it_runs_no_graph_until_it_prepares_its_first_revision() {
        let progress = starting_node();
        let missing = RemoteOperationFailure::unavailable(tenants());
        assert_eq!(
            progress.branch_publication_refusal(missing.clone()),
            BranchExchangeRefusal::RunsNoGraph
        );

        progress.refuse_graphs(7);
        assert_eq!(
            progress.branch_publication_refusal(missing.clone()),
            BranchExchangeRefusal::RunsNoGraph
        );

        progress.record_runtime_prepared(8, None);
        assert_eq!(
            progress.branch_publication_refusal(missing.clone()),
            BranchExchangeRefusal::Operation(missing)
        );
    }

    /// A refusal that names something else than a missing partition comes from one the node holds,
    /// so it keeps its meaning even while the node installs its first graphs.
    #[test]
    fn a_node_without_graphs_keeps_the_refusals_of_a_partition_it_holds() {
        let progress = starting_node();
        progress.refuse_graphs(7);
        for failure in [
            RemoteOperationFailure::rejected(tenants()),
            RemoteOperationFailure::not_ready(tenants()),
            RemoteOperationFailure::failed(tenants(), "the disk is full"),
        ] {
            assert_eq!(
                progress.branch_exchange_refusal(failure.clone()),
                BranchExchangeRefusal::Operation(failure)
            );
        }
    }
}
