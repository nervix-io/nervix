//! The interconnect requests through which another node asks the owner of the runtime state it
//! keeps or waits for.
//!
//! Layer: edges.
//!
//! - **Owns.** Decoding a replica's state synchronization and branch checkpoint listing requests,
//!   refusing a placement this node is not assigned, and encoding the answer, and the held question
//!   through which a node waiting for rows of materialized relay units asks their owner.
//! - **Depends on.** The runtime's answers and the interconnect's typed requests.
//! - **Must not know.** How the runtime keeps, catalogues or encodes the state it answers from.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_interconnect::{
    BranchCheckpointListingRequest, BranchCheckpointListingResponse, DescribeKafkaOffsets,
    FetchStateCheckpoint, KafkaStartRequest, MaterializedUnitsAwaitedRequest,
    RemoteOperationFailure, RemoteOperationSubject, StateSyncRequest, StateSyncResponse,
    SyncKafkaOffsets,
};

use super::{AppError, session_service::SessionServiceImpl};
use crate::runtime::RuntimeStatePlacement;

impl SessionServiceImpl {
    /// Answer the replicas that ask this node for the runtime state it owns, and the nodes whose
    /// waiters ask which branches of materialized relay units this node owns hold a row.
    pub(super) fn register_state_replication_interconnect_handlers(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let kafka_start_service = self.clone();
        self.inner
            .interconnect
            .register_handler::<KafkaStartRequest, _, _>(move |context, request| {
                let service = kafka_start_service.clone();
                async move {
                    let subject = RemoteOperationSubject::state(&request.placement);
                    if context.peer_node_id() != request.source.node_id() {
                        return Err(RemoteOperationFailure::rejected(subject));
                    }
                    service
                        .inner
                        .runtime
                        .answer_kafka_start(request)
                        .await
                        .map_err(|error| {
                            RemoteOperationFailure::failed(subject, format!("{error:#}"))
                        })
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let describe_kafka_offsets_service = self.clone();
        self.inner
            .interconnect
            .register_handler::<DescribeKafkaOffsets, _, _>(move |_context, request| {
                let service = describe_kafka_offsets_service.clone();
                async move { service.inner.runtime.describe_kafka_offsets(request) }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let kafka_offsets_service = self.clone();
        self.inner
            .interconnect
            .register_stream_handler::<SyncKafkaOffsets, _, _>(move |_context, request| {
                let service = kafka_offsets_service.clone();
                async move { service.inner.runtime.stream_kafka_offsets(request).await }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let checkpoint_service = self.clone();
        self.inner
            .interconnect
            .register_stream_handler::<FetchStateCheckpoint, _, _>(move |context, request| {
                let service = checkpoint_service.clone();
                async move {
                    let replica = context.peer_node_id();
                    #[cfg(feature = "testing")]
                    service
                        .inner
                        .runtime
                        .fault_injection()
                        .delay_replica_fetch_if_armed(replica, request.placement.state.kind())
                        .await;
                    service
                        .inner
                        .runtime
                        .stream_state_checkpoint(replica, request)
                        .await
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let state_sync_service = self.clone();
        self.inner
            .interconnect
            .register_handler::<StateSyncRequest, _, _>(move |context, request| {
                let service = state_sync_service.clone();
                async move {
                    let replica = context.peer_node_id();
                    #[cfg(feature = "testing")]
                    service
                        .inner
                        .runtime
                        .fault_injection()
                        .delay_replica_question_if_armed(replica, request.placement.state.kind())
                        .await;
                    let subject = RemoteOperationSubject::state(&request.placement);
                    let after = request.after;
                    let placement = match RuntimeStatePlacement::from_remote(request.placement) {
                        Ok(placement) => placement,
                        Err(reason) => {
                            return StateSyncResponse {
                                result: Err(RemoteOperationFailure::failed(
                                    subject,
                                    reason.to_string(),
                                )),
                            };
                        }
                    };
                    let Some(admitted) = service
                        .inner
                        .runtime
                        .resolve_state_replication_request(&placement)
                    else {
                        return StateSyncResponse {
                            result: Err(RemoteOperationFailure::rejected(subject)),
                        };
                    };
                    let answered = service
                        .inner
                        .runtime
                        .answer_state_sync_request(admitted.asked_by(replica), after)
                        .await;
                    let result = match answered {
                        Ok(Some(source)) => Ok(Some(source.describe().await)),
                        Ok(None) => Ok(None),
                        Err(error) => Err(error.current_context().as_remote_failure(subject)),
                    };
                    StateSyncResponse { result }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let checkpoint_listing_service = self.clone();
        self.inner
            .interconnect
            .register_handler::<BranchCheckpointListingRequest, _, _>(move |_context, request| {
                let service = checkpoint_listing_service.clone();
                async move {
                    let subject = RemoteOperationSubject::state(&request.lifecycle);
                    let placement = match RuntimeStatePlacement::from_remote(request.lifecycle) {
                        Ok(placement) => placement,
                        Err(reason) => {
                            return BranchCheckpointListingResponse {
                                result: Err(RemoteOperationFailure::failed(
                                    subject,
                                    reason.to_string(),
                                )),
                            };
                        }
                    };
                    let Some(admitted) = service
                        .inner
                        .runtime
                        .resolve_state_replication_request(&placement)
                    else {
                        return BranchCheckpointListingResponse {
                            result: Err(RemoteOperationFailure::rejected(subject)),
                        };
                    };
                    let listing = service
                        .inner
                        .runtime
                        .answer_branch_checkpoint_listing(admitted, request.after);
                    BranchCheckpointListingResponse {
                        result: Ok(listing),
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let units_awaited_service = self.clone();
        self.inner
            .interconnect
            .register_handler::<MaterializedUnitsAwaitedRequest, _, _>(move |_context, request| {
                let service = units_awaited_service.clone();
                async move {
                    service
                        .inner
                        .runtime
                        .materialized_units_changed(request)
                        .await
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        Ok(())
    }
}
