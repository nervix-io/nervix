//! Moving one sealed materialized snapshot between the node that owns it and one that needs it.
//!
//! Layer: control plane.
//!
//! - **Owns.** Describing a sealed generation to a requester, streaming its bytes over the bulk
//!   connection, and receiving and verifying one on the other side: into a staged file, which it
//!   opens for a node that only reads the rows, or into the state store of a node that keeps them.
//! - **Depends on.** The sealed snapshot form, the node's staging area and state store, the
//!   interconnect's bulk streams, and runtime state placements.
//! - **Must not know.** How a snapshot was built, what installing it means to the state that
//!   receives it, or when a copy in the store counts as this node's.
//!
//! Describing and transferring are separate steps. A requester that is already current learns so
//! from the description and no scan or encoding happens for it. A requester that needs bytes takes
//! them in bounded chunks backed by Transfer memory. A snapshot larger than the node's
//! transfer ceiling moves without either side holding it whole.
//!
//! A full staging area holds a transfer back on the requester's side only, and only one that is
//! staged there. The owner answers from a file where it has one or room for one, and otherwise
//! encodes the state while it is taken.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "sealed snapshot transfer installs a state generation during recovery or \
                  ownership handoff"
    )
)]

use std::future::Future;

use error_stack::{Report, ResultExt as _};
use futures_util::stream;
use nervix_interconnect::{
    RemoteOperationFailure, RemoteOperationFailureKind, RemoteOperationSubject, RequestError,
    StreamHandlerError, StreamingResponse,
};
use nervix_models::ClusterNodeName;
#[cfg(feature = "testing")]
use nervix_models::DomainNodeRef;
use nervix_primitives::sync::{Arc, StdArc};
use thiserror::Error;

use super::{
    CheckpointMetadata, RestoredMaterializedSnapshot, Runtime, RuntimeStatePlacement,
    RuntimeStateStore, SealedSource,
    materialized_state::{MaterializedRelayStateRead, OfferedSource},
    remote_dispatch::RemoteDispatcher,
    state_snapshot_transfer::{
        DescribeStateSnapshot, DescribedStateSnapshot, FetchStateSnapshot, SealedSnapshotEnvelope,
    },
    state_store::copies::{CopyReceiveError, CopyReceiver, ReceivedCopy},
};

#[derive(Debug, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "admitted materialized dependency reads fetch the selected sealed generation"
    )
)]
pub(in crate::runtime) enum MaterializedSnapshotExchangeError {
    #[error("the remote dispatcher is unavailable while fetching {placement} from '{target}'")]
    DispatcherUnavailable {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("failed to describe {placement} on node '{target}'")]
    Describe {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("node '{target}' described no generation of {placement} to a requester holding none")]
    NoGeneration {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("node '{target}' could not provide {placement}: {failure}")]
    RemoteFailure {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
        failure: RemoteOperationFailure,
    },
    #[error("failed to open the transfer for {placement} on node '{target}'")]
    OpenTransfer {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error(
        "node '{target}' declared {declared} bytes for {placement} but opened a {actual}-byte \
         transfer"
    )]
    TransferLength {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
        declared: u64,
        actual: u64,
    },
    #[error("failed to stage {placement} from node '{target}'")]
    Stage {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("failed while receiving {placement} from node '{target}'")]
    Receive {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("failed to write a staged chunk of {placement} from node '{target}'")]
    WriteChunk {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("failed to store {placement} from node '{target}'")]
    Store {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("failed to verify {placement} received from node '{target}'")]
    Verify {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("failed to open transferred {placement} from node '{target}'")]
    OpenSnapshot {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("failed to install transferred {placement} from node '{target}'")]
    Install {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("domain '{}' stopped while fetching {placement} from node '{target}'", placement.domain)]
    DomainStopped {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
}

impl MaterializedSnapshotExchangeError {
    fn from_stream_opening(
        error: Report<RequestError>,
        target: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
    ) -> Report<Self> {
        let subject = RemoteOperationSubject::state(&placement.to_remote());
        let failure = match error.downcast_ref::<RemoteOperationFailureKind>() {
            Some(RemoteOperationFailureKind::Rejected) => RemoteOperationFailure::rejected(subject),
            Some(RemoteOperationFailureKind::Unavailable) => {
                RemoteOperationFailure::unavailable(subject)
            }
            Some(RemoteOperationFailureKind::NotReady) => {
                RemoteOperationFailure::not_ready(subject)
            }
            Some(RemoteOperationFailureKind::Failed) | None => {
                return error.change_context(Self::OpenTransfer {
                    target: target.clone(),
                    placement: placement.clone(),
                });
            }
        };
        error.change_context(Self::RemoteFailure {
            target: target.clone(),
            placement: placement.clone(),
            failure,
        })
    }

    /// Whether the requested state is between assignments rather than having failed to read.
    ///
    /// A reader can observe the committed destination just before that destination activates its
    /// prepared state, or retain the previous destination just after it leaves the assignment.
    /// Both are ordinary absence for a materialized dependency: its declared policy decides
    /// whether to wait, skip, or use a default, and a later routing or state notification retries
    /// the read.
    pub(in crate::runtime) const fn is_between_assignments(&self) -> bool {
        matches!(
            self,
            Self::RemoteFailure {
                failure: RemoteOperationFailure::Rejected { .. }
                    | RemoteOperationFailure::Unavailable { .. }
                    | RemoteOperationFailure::NotReady { .. },
                ..
            }
        )
    }
}

/// What names and checks a stored copy of the generation `envelope` describes.
fn metadata_of(envelope: SealedSnapshotEnvelope) -> CheckpointMetadata {
    CheckpointMetadata {
        lineage: envelope.lineage,
        lsm: envelope.revision,
        length: envelope.length,
        digest: envelope.digest,
    }
}

impl Runtime {
    /// Describe what this node would transfer for a placement, sealing a generation if the
    /// requester needs one.
    pub(crate) async fn describe_sealed_materialized_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        after_revision: Option<nervix_models::CheckpointRevision>,
    ) -> Result<DescribedStateSnapshot, RemoteOperationFailure> {
        let subject = RemoteOperationSubject::state(&placement.to_remote());
        let owner = if self.inner.remote_dispatcher.load().is_some() {
            self.resolve_state_replication_request(placement)
                .ok_or_else(|| RemoteOperationFailure::unavailable(subject.clone()))?
                .owner
        } else {
            // Local state-exchange fixtures have no dispatcher and exercise an owner directly.
            true
        };
        let state = match self.inner.state_replication_routing.resolve(placement) {
            Some(route) => match route.state().as_deref() {
                Some(super::state_replication::routing::ReplicatedState::MaterializedRelay(
                    state,
                )) => Some(super::ReplicatedMaterializedRelayState::read(state)),
                _ => None,
            },
            None => None,
        };
        let Some(state) = state else {
            return Err(RemoteOperationFailure::unavailable(subject));
        };
        // Another node waits for this answer, so the description never waits for this node's staging
        // room: a generation with no room for a file is described from its rows.
        let described = if owner {
            state
                .describe_after(
                    &self.inner.executor,
                    &self.inner.snapshot_staging,
                    after_revision,
                )
                .await
        } else {
            state
                .describe_after_installed(
                    &self.inner.executor,
                    &self.inner.snapshot_staging,
                    after_revision,
                )
                .await
        };
        match described {
            Ok(Some(descriptor)) => Ok(DescribedStateSnapshot::Sealed(SealedSnapshotEnvelope {
                length: descriptor.length,
                digest: descriptor.digest,
                lineage: descriptor.lineage,
                revision: descriptor.revision,
                branch_generation: descriptor.branch_generation,
            })),
            Ok(None) => Ok(DescribedStateSnapshot::Current),
            Err(error) => Err(RemoteOperationFailure::failed(subject, error.to_string())),
        }
    }

    /// Open the bounded stream of one sealed generation's bytes.
    ///
    /// The generation is named by revision, so an owner that has already replaced it refuses
    /// rather than substituting a different one under the description the requester holds.
    pub(crate) async fn stream_sealed_materialized_snapshot(
        &self,
        request: FetchStateSnapshot,
    ) -> Result<StreamingResponse, Report<StreamHandlerError>> {
        let placement = RuntimeStatePlacement::from_remote(request.placement)
            .map_err(StreamHandlerError::with_cause)?;
        if self.inner.remote_dispatcher.load().is_some()
            && self.resolve_state_replication_request(&placement).is_none()
        {
            let subject = RemoteOperationSubject::state(&placement.to_remote());
            return Err(Report::new(RemoteOperationFailure::unavailable(subject))
                .change_context(StreamHandlerError::PreconditionChanged));
        }
        let state = match self.inner.state_replication_routing.resolve(&placement) {
            Some(route) => match route.state().as_deref() {
                Some(super::state_replication::routing::ReplicatedState::MaterializedRelay(
                    state,
                )) => Some(super::ReplicatedMaterializedRelayState::read(state)),
                _ => None,
            },
            None => None,
        };
        let Some(state) = state else {
            let subject = RemoteOperationSubject::state(&placement.to_remote());
            return Err(
                Report::new(RemoteOperationFailure::unavailable(subject)).change_context(
                    StreamHandlerError::new(format!(
                        "this node is not currently assigned materialized state for {} '{}'",
                        placement.kind.as_str(),
                        placement.identifier.as_str()
                    )),
                ),
            );
        };
        let offered = state
            .offered_at(request.revision, &self.inner.executor)
            .await
            .map_err(StreamHandlerError::with_cause)?;
        let Some(offered) = offered else {
            return Err(Report::new(StreamHandlerError::PreconditionChanged));
        };
        match offered.source {
            OfferedSource::File(artifact) => {
                let chunk_bytes = self.inner.executor.limits().bulk_chunk_bytes.as_u64();
                let reader = artifact
                    .open_reader()
                    .await
                    .map_err(StreamHandlerError::with_cause)?;
                let chunks = stream::try_unfold(
                    (artifact, reader),
                    move |(artifact, mut reader)| async move {
                        let chunk = reader
                            .next_chunk_for(chunk_bytes, nervix_execution::DataKind::Transfer)
                            .await
                            .map_err(StreamHandlerError::with_cause)?;
                        Ok::<_, Report<StreamHandlerError>>(
                            chunk.map(|chunk| (chunk, (artifact, reader))),
                        )
                    },
                );
                Ok(StreamingResponse::new(offered.length, chunks))
            }
            // One group's section is held while its bytes are taken. A reader takes the disk and
            // the memory it needs before it opens the transfer, so it always takes the next bytes.
            OfferedSource::Rows(parts) => {
                let executor = self.inner.executor.clone();
                let parts =
                    stream::try_unfold((executor, parts), |(executor, mut parts)| async move {
                        let part = parts
                            .next(&executor)
                            .await
                            .map_err(StreamHandlerError::with_cause)?;
                        Ok::<_, Report<StreamHandlerError>>(
                            part.map(|part| (part, (executor, parts))),
                        )
                    });
                Ok(StreamingResponse::new(offered.length, parts))
            }
        }
    }

    /// Fetch one relay's sealed materialized snapshot from the node that owns it.
    ///
    /// The bytes are staged on disk as they arrive and accepted only when their length and digest
    /// match what the owner declared, so a cancelled, truncated or corrupted transfer leaves the
    /// caller with nothing to install rather than with part of a generation.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "admitted materialized dependency reads fetch the selected sealed generation"
        )
    )]
    pub(in crate::runtime) async fn fetch_sealed_materialized_snapshot(
        &self,
        target_node_id: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        schema: &nervix_primitives::sync::StdArc<arrow_schema::Schema>,
        after_revision: Option<nervix_models::CheckpointRevision>,
    ) -> error_stack::Result<Option<RestoredMaterializedSnapshot>, MaterializedSnapshotExchangeError>
    {
        let Some(envelope) = self
            .describe_materialized_snapshot_from(target_node_id, placement, after_revision)
            .await?
        else {
            return Ok(None);
        };
        self.fetch_described_materialized_snapshot(target_node_id, placement, schema, envelope)
            .await
            .map(|(_, snapshot)| Some(snapshot))
    }

    /// Describe the selected owner's exact sealed generation before deciding whether bytes are
    /// needed. Readers that retain contents compare the complete envelope, not only its revision.
    /// The configured describe timeout covers sealing behind the owner's data-path semaphore.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "materialized readers describe the selected owner before each read"
        )
    )]
    pub(in crate::runtime) async fn describe_materialized_snapshot_from(
        &self,
        target_node_id: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        after_revision: Option<nervix_models::CheckpointRevision>,
    ) -> error_stack::Result<Option<SealedSnapshotEnvelope>, MaterializedSnapshotExchangeError>
    {
        let dispatcher = self.materialized_snapshot_dispatcher(target_node_id, placement)?;
        // The owner seals its generation behind its data-path semaphore before it answers: a busy
        // owner costs the description latency, and only its liveness ends the wait. When a
        // connection to a live owner breaks on the way, ask again over its replacement connection.
        let described = dispatcher
            .retry::<DescribeStateSnapshot>(target_node_id)
            .until_answered(|| {
                dispatcher.request(
                    target_node_id,
                    DescribeStateSnapshot {
                        placement: placement.to_remote(),
                        after_revision,
                    },
                )
            })
            .await
            .change_context_lazy(|| MaterializedSnapshotExchangeError::Describe {
                target: target_node_id.clone(),
                placement: placement.clone(),
            })?
            .map_err(|failure| {
                Report::new(MaterializedSnapshotExchangeError::RemoteFailure {
                    target: target_node_id.clone(),
                    placement: placement.clone(),
                    failure,
                })
            })?;
        Ok(match described {
            DescribedStateSnapshot::Current => None,
            DescribedStateSnapshot::Sealed(envelope) => Some(envelope),
        })
    }

    /// Open and receive every chunk of one described generation into a freshly staged artifact,
    /// asking again over a replacement bulk connection when a connection to a live owner is lost
    /// before opening or midway through the stream.
    ///
    /// Each attempt waits for this node's staging room before it opens the transfer, and receives
    /// into that room without asking for anything more.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "materialized readers stream a described sealed generation and retry on lost \
                      bulk connections"
        )
    )]
    async fn receive_described_materialized_snapshot(
        &self,
        dispatcher: &RemoteDispatcher,
        target_node_id: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        envelope: SealedSnapshotEnvelope,
    ) -> error_stack::Result<
        super::snapshot_staging::StagedSnapshotWriter,
        MaterializedSnapshotExchangeError,
    > {
        let staging_refused = || MaterializedSnapshotExchangeError::Stage {
            target: target_node_id.clone(),
            placement: placement.clone(),
        };
        dispatcher
            .retry_stream::<FetchStateSnapshot>(target_node_id)
            .until_answered(|| async {
                let room = self
                    .inner
                    .snapshot_staging
                    .reserve(envelope.length)
                    .await
                    .change_context_lazy(staging_refused)?;
                let mut body = dispatcher
                    .request_stream(
                        target_node_id,
                        FetchStateSnapshot {
                            placement: placement.to_remote(),
                            revision: envelope.checkpoint_revision(),
                        },
                    )
                    .await
                    .map_err(|error| {
                        MaterializedSnapshotExchangeError::from_stream_opening(
                            error,
                            target_node_id,
                            placement,
                        )
                    })?;
                if body.content_length() != envelope.length {
                    return Err(Report::new(
                        MaterializedSnapshotExchangeError::TransferLength {
                            target: target_node_id.clone(),
                            placement: placement.clone(),
                            declared: envelope.length,
                            actual: body.content_length(),
                        },
                    ));
                }
                let mut staged = room.open().await.change_context_lazy(staging_refused)?;
                let mut held_first_chunk = false;
                while let Some(chunk) = body.next_received().await.change_context_lazy(|| {
                    MaterializedSnapshotExchangeError::Receive {
                        target: target_node_id.clone(),
                        placement: placement.clone(),
                    }
                })? {
                    nervix_primitives::task::consume_budget().await;
                    if !held_first_chunk {
                        held_first_chunk = true;
                        // A scenario can hold this transfer at its first chunk and ask
                        // maintenance to sweep while the receive window is still backed.
                        self.inner
                            .fault_injection
                            .hold_materialized_snapshot_fetch_if_armed(
                                dispatcher.local_node_id(),
                                || {
                                    if let Some(store) = &self.inner.state_store {
                                        store.staging_signals().sweep_owed();
                                    }
                                },
                            )
                            .await;
                    }
                    staged.write_chunk(chunk).await.change_context_lazy(|| {
                        MaterializedSnapshotExchangeError::WriteChunk {
                            target: target_node_id.clone(),
                            placement: placement.clone(),
                        }
                    })?;
                }
                // EOF ends transport ownership. File verification and Arrow materialization are
                // local work and must not retain a shared transfer request or connection-stream
                // permit.
                drop(body);
                Ok(staged)
            })
            .await
    }

    /// Receive every chunk of one described generation straight into `store`, as a copy of
    /// `placement` that the store holds and does not select yet, and check it against its
    /// description. A connection to a live owner that is lost on the way costs the attempt, as it
    /// does for a staged one.
    ///
    /// The one chunk the receiver keeps in memory is admitted together with the transfer's own
    /// window, before the transfer opens, so the receive never waits for memory while the owner
    /// waits for it. The bytes pass from that window into the store, and no staging room is taken.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a relay's replica stores each generation its owner offers and receives it \
                      again on lost bulk connections"
        )
    )]
    async fn store_described_materialized_snapshot(
        &self,
        dispatcher: &RemoteDispatcher,
        target_node_id: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        store: &Arc<RuntimeStateStore>,
        envelope: SealedSnapshotEnvelope,
    ) -> error_stack::Result<ReceivedCopy, MaterializedSnapshotExchangeError> {
        let store_refused = || MaterializedSnapshotExchangeError::Store {
            target: target_node_id.clone(),
            placement: placement.clone(),
        };
        let metadata = metadata_of(envelope);
        dispatcher
            .retry_stream::<FetchStateSnapshot>(target_node_id)
            .until_answered(|| async {
                let (mut body, buffer) = dispatcher
                    .request_stream_with_buffer(
                        target_node_id,
                        FetchStateSnapshot {
                            placement: placement.to_remote(),
                            revision: envelope.checkpoint_revision(),
                        },
                        CopyReceiver::chunk_charge(&metadata),
                    )
                    .await
                    .map_err(|error| {
                        MaterializedSnapshotExchangeError::from_stream_opening(
                            error,
                            target_node_id,
                            placement,
                        )
                    })?;
                if body.content_length() != envelope.length {
                    return Err(Report::new(
                        MaterializedSnapshotExchangeError::TransferLength {
                            target: target_node_id.clone(),
                            placement: placement.clone(),
                            declared: envelope.length,
                            actual: body.content_length(),
                        },
                    ));
                }
                let mut copy =
                    RuntimeStateStore::receive_copy_within(store, placement, metadata, buffer)
                        .await
                        .change_context_lazy(store_refused)?;
                while let Some(chunk) = body.next_received().await.change_context_lazy(|| {
                    MaterializedSnapshotExchangeError::Receive {
                        target: target_node_id.clone(),
                        placement: placement.clone(),
                    }
                })? {
                    nervix_primitives::task::consume_budget().await;
                    copy.write(chunk.as_ref())
                        .await
                        .change_context_lazy(store_refused)?;
                }
                // EOF ends transport ownership: what is left is this node's own work.
                drop(body);
                match copy.finish().await {
                    Ok(received) => Ok(received),
                    Err(error) => {
                        let failure = match error.current_context() {
                            CopyReceiveError::Truncated { .. }
                            | CopyReceiveError::DigestMismatch => {
                                MaterializedSnapshotExchangeError::Verify {
                                    target: target_node_id.clone(),
                                    placement: placement.clone(),
                                }
                            }
                            CopyReceiveError::Storage => store_refused(),
                        };
                        Err(error.change_context(failure))
                    }
                }
            })
            .await
    }

    /// Take exactly a described generation with `receive`, which opens its transfer. When
    /// publication replaced it before opening, re-describe and take the replacement while the
    /// owner lives. Returns what was taken with the envelope that describes it, so nobody keeps new
    /// contents under a preceding identity.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "materialized readers and replicas follow an owner to the generation it \
                      seals now"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies where one described generation is received")
    )]
    async fn receive_current_generation<T, F, Fut>(
        &self,
        target_node_id: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        envelope: SealedSnapshotEnvelope,
        receive: F,
    ) -> error_stack::Result<(SealedSnapshotEnvelope, T), MaterializedSnapshotExchangeError>
    where
        F: Fn(SealedSnapshotEnvelope) -> Fut,
        Fut: Future<Output = error_stack::Result<T, MaterializedSnapshotExchangeError>>,
    {
        #[cfg(feature = "testing")]
        self.inner
            .fault_injection
            .pause_materialized_snapshot_opening_if_armed(DomainNodeRef::node_in(
                placement.domain.clone(),
                placement.kind,
                &placement.identifier,
            ))
            .await;
        // The opening and transfer wait for their owner for as long as the owner lives, retrying
        // over replacement bulk connections when a link breaks on the way. A producer that
        // replaced the generation it was asked for refuses the opening as a changed precondition:
        // the fetch describes the owner again and opens the replacement, and ends as not ready
        // only when no replacement exists.
        let error = match receive(envelope).await {
            Ok(received) => return Ok((envelope, received)),
            Err(error) => error,
        };
        if !error
            .downcast_ref::<RequestError>()
            .is_some_and(RequestError::is_stream_precondition_change)
        {
            return Err(error);
        }
        // Keep the retry state off the ordinary read's inline future: its one allocation exists
        // only after a producer refuses the first opening.
        Box::pin(async {
            let mut refused_revision = envelope.checkpoint_revision();
            loop {
                nervix_primitives::task::consume_budget().await;
                let Some(envelope) = self
                    .describe_materialized_snapshot_from(target_node_id, placement, None)
                    .await?
                else {
                    return Err(Report::new(
                        MaterializedSnapshotExchangeError::NoGeneration {
                            target: target_node_id.clone(),
                            placement: placement.clone(),
                        },
                    ));
                };
                if envelope.checkpoint_revision() == refused_revision {
                    // The producer has not published a replacement for the refused generation.
                    // Preserve the materialized dependency's WAIT/SKIP policy instead of turning
                    // temporary absence into a record error.
                    return Err(Report::new(
                        MaterializedSnapshotExchangeError::RemoteFailure {
                            target: target_node_id.clone(),
                            placement: placement.clone(),
                            failure: RemoteOperationFailure::not_ready(
                                RemoteOperationSubject::state(&placement.to_remote()),
                            ),
                        },
                    ));
                }
                match receive(envelope).await {
                    Ok(received) => return Ok((envelope, received)),
                    Err(error)
                        if error
                            .downcast_ref::<RequestError>()
                            .is_some_and(RequestError::is_stream_precondition_change) =>
                    {
                        refused_revision = envelope.checkpoint_revision();
                    }
                    Err(error) => return Err(error),
                }
            }
        })
        .await
    }

    /// Receive and verify exactly a described generation, or the one that replaced it, and return
    /// it with the envelope that describes it.
    ///
    /// The copy waits for this node's staging room before it opens the transfer, and receives into
    /// that room without asking for anything more. An owner without staging room of its own encodes
    /// its state while the transfer takes it, so a reader that kept it waiting could keep the
    /// owner's memory from the very work this node's room waits for.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "materialized readers fetch a changed sealed generation"
        )
    )]
    pub(in crate::runtime) async fn fetch_described_materialized_snapshot(
        &self,
        target_node_id: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        schema: &nervix_primitives::sync::StdArc<arrow_schema::Schema>,
        envelope: SealedSnapshotEnvelope,
    ) -> error_stack::Result<
        (SealedSnapshotEnvelope, RestoredMaterializedSnapshot),
        MaterializedSnapshotExchangeError,
    > {
        let dispatcher = self.materialized_snapshot_dispatcher(target_node_id, placement)?;
        let (envelope, staged) = self
            .receive_current_generation(target_node_id, placement, envelope, |envelope| {
                self.receive_described_materialized_snapshot(
                    &dispatcher,
                    target_node_id,
                    placement,
                    envelope,
                )
            })
            .await?;
        let staged = staged
            .finish(envelope.digest)
            .await
            .change_context_lazy(|| MaterializedSnapshotExchangeError::Verify {
                target: target_node_id.clone(),
                placement: placement.clone(),
            })?;
        let mut restored = RestoredMaterializedSnapshot::open_relay(
            &self.inner.executor,
            schema,
            SealedSource::staged(staged),
        )
        .await
        .change_context_lazy(|| MaterializedSnapshotExchangeError::OpenSnapshot {
            target: target_node_id.clone(),
            placement: placement.clone(),
        })?;
        restored.lineage = envelope.lineage;
        Ok((envelope, restored))
    }

    /// Receive into `store` what the owner of `placement` holds beyond `after_revision`. The copy
    /// is complete and checked, and the store does not select it yet. `None` when the owner holds
    /// nothing newer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a relay's replica fetches each generation its owner offers into its store"
        )
    )]
    pub(in crate::runtime) async fn receive_materialized_copy(
        &self,
        target_node_id: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        after_revision: nervix_models::CheckpointRevision,
        store: &Arc<RuntimeStateStore>,
    ) -> error_stack::Result<Option<ReceivedCopy>, MaterializedSnapshotExchangeError> {
        let Some(envelope) = self
            .describe_materialized_snapshot_from(target_node_id, placement, Some(after_revision))
            .await?
        else {
            return Ok(None);
        };
        let dispatcher = self.materialized_snapshot_dispatcher(target_node_id, placement)?;
        let (_, received) = self
            .receive_current_generation(target_node_id, placement, envelope, |envelope| {
                self.store_described_materialized_snapshot(
                    &dispatcher,
                    target_node_id,
                    placement,
                    store,
                    envelope,
                )
            })
            .await?;
        Ok(Some(received))
    }

    /// What this node asks `target_node_id` for a generation of `placement` through.
    fn materialized_snapshot_dispatcher(
        &self,
        target_node_id: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<StdArc<RemoteDispatcher>, MaterializedSnapshotExchangeError> {
        self.inner.remote_dispatcher.load_full().ok_or_else(|| {
            Report::new(MaterializedSnapshotExchangeError::DispatcherUnavailable {
                target: target_node_id.clone(),
                placement: placement.clone(),
            })
        })
    }

    /// Refresh one materialized relay state from the node that owns it, installing whatever it
    /// sealed. Reports the revision installed, if any.
    ///
    /// The rows are in this node's memory alone, which suits the unit that starts here and saves
    /// them itself. A replica stores what it copies first, through
    /// [`Self::receive_materialized_copy`].
    pub(in crate::runtime) async fn install_materialized_snapshot_from(
        &self,
        target_node_id: &ClusterNodeName,
        state: &MaterializedRelayStateRead,
        installer: &super::MaterializedRelaySnapshotInstaller,
        after_revision: Option<nervix_models::CheckpointRevision>,
    ) -> error_stack::Result<
        Option<nervix_models::CheckpointRevision>,
        MaterializedSnapshotExchangeError,
    > {
        let Some(restored) = self
            .fetch_sealed_materialized_snapshot(
                target_node_id,
                state.placement(),
                state.schema(),
                after_revision,
            )
            .await?
        else {
            return Ok(None);
        };
        let revision = nervix_models::CheckpointRevision::new(restored.lineage, restored.revision);
        installer.install(restored).change_context_lazy(|| {
            MaterializedSnapshotExchangeError::Install {
                target: target_node_id.clone(),
                placement: state.placement().clone(),
            }
        })?;
        Ok(Some(revision))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{DomainName, ModelKind, ModelName, SchemaFingerprint};

    use super::*;
    use crate::runtime::RuntimeState;

    #[nervix_primitives::test]
    async fn snapshot_stream_refuses_a_placement_this_node_does_not_own() {
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse("snapshot_test").assured("the test domain name is valid"),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::parse("unassigned_relay")
                .assured("the test relay name is valid"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let error = Runtime::new()
            .stream_sealed_materialized_snapshot(FetchStateSnapshot {
                placement: placement.to_remote(),
                revision: nervix_models::CheckpointRevision::new(
                    placement.checkpoint_lineage.current(),
                    1,
                ),
            })
            .await
            .err()
            .assured("a fresh runtime owns no materialized state");

        let message = error.current_context().to_string();
        assert!(message.contains("not currently assigned materialized state"));
        assert!(message.contains("unassigned_relay"));
    }
}
