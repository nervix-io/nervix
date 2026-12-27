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

use error_stack::{Report, ResultExt as _};
use nervix_interconnect::{
    BranchExchangeRefusal, BranchOwnershipRequest, BranchOwnershipResponse,
    BranchPublicationRequest, BranchPublicationResponse, BranchTablePageRequest,
    HandlerRegistrationError, HandoffReleasesRequest, RemoteOperationFailure, Transport,
};

use super::{AppError, completion::ApplicationProgressState, session_service::SessionServiceImpl};
use crate::runtime::Runtime;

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

    /// What this node answers to a partition owner's publication that its runtime refused with
    /// `failure`.
    ///
    /// Before this node has prepared its first runtime revision, or when it could not build the
    /// committed graphs, it holds no partition and runs no branch. Answering
    /// [`BranchExchangeRefusal::RunsNoGraph`] lets the owner treat it as without graphs until it
    /// installs its first graphs and takes the complete table on the next change or maintenance
    /// round.
    fn branch_publication_refusal(&self, failure: RemoteOperationFailure) -> BranchExchangeRefusal {
        if let RemoteOperationFailure::Unavailable { .. } = failure
            && !self.runs_graphs()
        {
            return BranchExchangeRefusal::RunsNoGraph;
        }
        BranchExchangeRefusal::Operation(failure)
    }
}

/// Registers the partition-exchange handlers before this node answers health probes, so a peer
/// that observes this node as live during startup never meets an unregistered handler.
pub(in crate::application) fn register_branch_exchange_handlers(
    interconnect: &Transport,
    runtime: Runtime,
    application_progress: ApplicationProgressState,
) -> Result<(), Report<HandlerRegistrationError>> {
    let ownership_runtime = runtime.clone();
    let ownership_progress = application_progress.clone();
    interconnect.register_handler::<BranchOwnershipRequest, _, _>(move |context, request| {
        let runtime = ownership_runtime.clone();
        let progress = ownership_progress.clone();
        let peer = context.peer_node_id().clone();
        async move {
            let answer = runtime.answer_branch_ownership(&peer, request).await;
            BranchOwnershipResponse {
                result: answer.map_err(|failure| progress.branch_exchange_refusal(failure)),
            }
        }
    })?;
    let publication_runtime = runtime.clone();
    let publication_progress = application_progress.clone();
    interconnect.register_handler::<BranchPublicationRequest, _, _>(move |context, request| {
        let runtime = publication_runtime.clone();
        let progress = publication_progress.clone();
        let peer = context.peer_node_id().clone();
        async move {
            let answer = runtime.answer_branch_publication(&peer, request).await;
            BranchPublicationResponse {
                result: answer.map_err(|failure| progress.branch_publication_refusal(failure)),
            }
        }
    })?;
    interconnect.register_handler::<BranchTablePageRequest, _, _>(move |_context, request| {
        let runtime = runtime.clone();
        let progress = application_progress.clone();
        async move {
            let answer = runtime.answer_branch_table_page(&request);
            BranchOwnershipResponse {
                result: answer.map_err(|failure| progress.branch_exchange_refusal(failure)),
            }
        }
    })
}

impl SessionServiceImpl {
    pub(super) fn register_handoff_releases_handler(&self) -> error_stack::Result<(), AppError> {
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

    /// A starting node has not prepared its first runtime revision yet, so it runs no branch and
    /// answers `RunsNoGraph` to a partition owner's publication until it prepares a revision. Once
    /// it runs graphs, a missing partition stays an ordinary unavailable refusal.
    #[test]
    fn a_starting_follower_answers_runs_no_graph_to_publications_until_it_prepares_graphs() {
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
                BranchExchangeRefusal::Operation(failure.clone())
            );
            assert_eq!(
                progress.branch_publication_refusal(failure.clone()),
                BranchExchangeRefusal::Operation(failure)
            );
        }
    }
}
