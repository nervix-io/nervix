//! Installing one restored checkpoint on every node that keeps a copy of it.
//!
//! A checkpoint goes out while it is converted: every node takes a piece before the next one is
//! converted. So a restore holds no more of a checkpoint than the room beside its archive, and a node
//! takes it straight into its state store.
//!
//! Layer: control plane.
//! - **Owns.** Each node's upload of a checkpoint, the order its bytes are sent in, and the count of
//!   what each node took.
//! - **Depends on.** Converted checkpoints, this node's restore storage, and the interconnect's
//!   installation requests.
//! - **Must not know.** What a checkpoint holds, or how the schedule placed it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeMap;

use arch_into::ArchInto as _;
use error_stack::Report;
use futures_util::future::BoxFuture;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{StatePlacementEnvelope, backup::RestoreStateInventory};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeName, CoordinationIdentity, DomainName, RestoreStateAuthority,
};
use nervix_primitives::sync::Arc;

use super::{
    branch_state::BranchStateRestoreError,
    conversions::{CheckpointConversion, InstallationRoom},
    runner::StepFailure,
};
use crate::{
    application::{
        backup::{
            interconnect::{InstallRestoredStateAction, InstallRestoredStateRequest},
            restore_storage::StagedBytes,
        },
        session_service::SessionServiceImpl,
    },
    runtime::{
        RESTORE_STATE_CHUNK_BYTES, RestoredRuntimeState, RestoredUploadIdentity, StagedArtifact,
    },
};

/// A checkpoint as the restored schedule places it, whose bytes are still to be converted.
pub(super) struct PlacedCheckpoint<'a> {
    pub(super) placement: StatePlacementEnvelope,
    pub(super) branch_fingerprint: Option<BranchKeyFingerprint>,
    pub(super) revision: u64,
    /// Every node that keeps a copy of it.
    pub(super) assigned: &'a [ClusterNodeName],
}

impl PlacedCheckpoint<'_> {
    /// How the step ends when this checkpoint could not be converted. A conversion that finds no
    /// room lets the restore return its charge and wait for what it needs.
    pub(super) fn conversion_failure<C>(&self, error: &Report<C>) -> StepFailure {
        match BranchStateRestoreError::missing_room(error) {
            Some(room) => StepFailure::MissingRoom { room },
            None => StepFailure::Failed(format!(
                "{} '{}': {error:#}",
                self.placement.kind.as_str(),
                self.placement.identifier
            )),
        }
    }
}

/// Installs the checkpoints of one installation, one after another.
pub(super) struct CheckpointInstaller<'a> {
    pub(super) service: &'a SessionServiceImpl,
    pub(super) authority: &'a RestoreStateAuthority,
    /// Where each checkpoint is converted.
    pub(super) room: InstallationRoom<'a>,
}

impl CheckpointInstaller<'_> {
    /// Installs the checkpoint `conversion` gives and counts it in `inventories`. Nothing is
    /// installed when the archive holds nothing the checkpoint would keep.
    ///
    /// The installation runs from the heap. The step that installs a domain's state calls this once
    /// for every kind of state, and would otherwise carry a whole conversion of each kind on its
    /// stack.
    pub(super) fn install_converted<'i, C: CheckpointConversion>(
        &'i self,
        checkpoint: PlacedCheckpoint<'i>,
        conversion: &'i C,
        inventories: &'i mut BTreeMap<ClusterNodeName, RestoreStateInventory>,
    ) -> BoxFuture<'i, Result<(), StepFailure>> {
        Box::pin(async move {
            let converted = self
                .room
                .convert(conversion)
                .await
                .map_err(|error| checkpoint.conversion_failure(&error))?;
            let Some(mut pieces) = converted else {
                return Ok(());
            };
            let mut upload =
                CheckpointUpload::begin(self, &checkpoint, pieces.length(), pieces.digest())
                    .await?;
            loop {
                nervix_primitives::task::consume_budget().await;
                let piece = pieces
                    .next()
                    .await
                    .map_err(|error| checkpoint.conversion_failure(&error))?;
                let Some(piece) = piece else {
                    break;
                };
                let length = piece.length();
                // The piece is let go of once every node took it: its room is what the next one is
                // converted in.
                upload
                    .send(StagedBytes {
                        file: piece,
                        position: 0,
                        length,
                    })
                    .await?;
            }
            upload.finish(inventories).await
        })
    }

    /// Installs the checkpoint whose native form `bytes` already are, under their `digest`, and
    /// counts it in `inventories`.
    pub(super) async fn install_native(
        &self,
        checkpoint: PlacedCheckpoint<'_>,
        bytes: StagedBytes,
        digest: [u8; 32],
        inventories: &mut BTreeMap<ClusterNodeName, RestoreStateInventory>,
    ) -> Result<(), StepFailure> {
        let mut upload = CheckpointUpload::begin(self, &checkpoint, bytes.length, digest).await?;
        upload.send(bytes).await?;
        upload.finish(inventories).await
    }
}

/// The upload of one checkpoint to every node that keeps a copy of it.
struct CheckpointUpload<'a> {
    service: &'a SessionServiceImpl,
    targets: Vec<UploadTarget>,
    /// What the whole checkpoint takes.
    length: u64,
    /// How much of it every node took.
    sent: u64,
}

/// One node's part of an upload.
struct UploadTarget {
    node: ClusterNodeName,
    upload: RestoredUploadIdentity,
}

impl<'a> CheckpointUpload<'a> {
    /// Starts the upload of `checkpoint`, `length` bytes under `digest`, on every node it is
    /// assigned to.
    async fn begin(
        installer: &CheckpointInstaller<'a>,
        checkpoint: &PlacedCheckpoint<'_>,
        length: u64,
        digest: [u8; 32],
    ) -> Result<Self, StepFailure> {
        let service = installer.service;
        let mut targets = Vec::with_capacity(checkpoint.assigned.len());
        for node in checkpoint.assigned {
            nervix_primitives::task::consume_budget().await;
            let upload = service
                .inner
                .interconnect
                .next_coordination_identity()
                .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
            let target = UploadTarget {
                node: node.clone(),
                upload: RestoredUploadIdentity {
                    upload,
                    domain: checkpoint.placement.domain.clone(),
                    authority: installer.authority.clone(),
                },
            };
            if target.is_local(service) {
                let described = RestoredRuntimeState {
                    placement: checkpoint.placement.clone(),
                    branch_fingerprint: checkpoint.branch_fingerprint,
                    revision: checkpoint.revision,
                    length,
                    digest,
                };
                service
                    .begin_restored_checkpoint(&target.upload, described)
                    .await
                    .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
            } else {
                let branch_fingerprint = checkpoint
                    .branch_fingerprint
                    .map(|fingerprint| *fingerprint.fingerprint());
                target
                    .request(
                        service,
                        InstallRestoredStateAction::Begin {
                            placement: checkpoint.placement.clone(),
                            branch_fingerprint,
                            revision: checkpoint.revision,
                            length,
                            digest,
                        },
                    )
                    .await?;
            }
            targets.push(target);
        }
        Ok(Self {
            service,
            targets,
            length,
            sent: 0,
        })
    }

    /// Sends `bytes`, which follow those sent before, to one node after another.
    async fn send(&mut self, bytes: StagedBytes) -> Result<(), StepFailure> {
        for target in &self.targets {
            nervix_primitives::task::consume_budget().await;
            if target.is_local(self.service) {
                self.service
                    .append_staged_bytes(&target.upload, self.sent, bytes.clone())
                    .await
                    .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
            } else {
                target.send_chunks(self.service, self.sent, &bytes).await?;
            }
        }
        self.sent = self
            .sent
            .checked_add(bytes.length)
            .assured("what is sent of a checkpoint adds up to its length");
        Ok(())
    }

    /// Completes the upload on every node and counts the checkpoint in each node's inventory.
    async fn finish(
        self,
        inventories: &mut BTreeMap<ClusterNodeName, RestoreStateInventory>,
    ) -> Result<(), StepFailure> {
        for target in self.targets {
            nervix_primitives::task::consume_budget().await;
            if target.is_local(self.service) {
                self.service
                    .finish_restored_checkpoint(&target.upload)
                    .await
                    .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
            } else {
                target
                    .request(self.service, InstallRestoredStateAction::Finish)
                    .await?;
            }
            let inventory = inventories.entry(target.node).or_default();
            inventory.checkpoints = inventory.checkpoints.checked_add(1).ok_or_else(|| {
                StepFailure::Failed("restore checkpoint count exceeds address space".to_string())
            })?;
            inventory.payload_bytes = inventory
                .payload_bytes
                .checked_add(self.length)
                .ok_or_else(|| {
                    StepFailure::Failed("restore state length exceeds address space".to_string())
                })?;
        }
        Ok(())
    }
}

impl UploadTarget {
    fn is_local(&self, service: &SessionServiceImpl) -> bool {
        &self.node == service.inner.consensus.local_node_id()
    }

    /// Sends `bytes`, which start at `offset` of the checkpoint, to this remote node, one stored
    /// chunk in each request.
    async fn send_chunks(
        &self,
        service: &SessionServiceImpl,
        offset: u64,
        bytes: &StagedBytes,
    ) -> Result<(), StepFailure> {
        let exceeds =
            || StepFailure::Failed("restore state offset exceeds address space".to_string());
        let whole: u64 = RESTORE_STATE_CHUNK_BYTES.arch_into();
        let mut sent = 0_u64;
        while sent < bytes.length {
            nervix_primitives::task::consume_budget().await;
            let position = bytes.position.checked_add(sent).ok_or_else(exceeds)?;
            let left = bytes
                .length
                .checked_sub(sent)
                .verified("the loop admits only offsets below the length");
            let payload = read_sent_chunk(bytes.file.clone(), position, left.min(whole)).await?;
            let length: u64 = payload.len().arch_into();
            let offset = offset.checked_add(sent).ok_or_else(exceeds)?;
            self.request(
                service,
                InstallRestoredStateAction::Chunk { offset, payload },
            )
            .await?;
            sent = sent.checked_add(length).ok_or_else(exceeds)?;
        }
        Ok(())
    }

    /// Asks this remote node to take the next step of its upload.
    async fn request(
        &self,
        service: &SessionServiceImpl,
        action: InstallRestoredStateAction,
    ) -> Result<(), StepFailure> {
        service
            .send_restored_state_action(
                &self.node,
                &self.upload.upload,
                &self.upload.domain,
                &self.upload.authority,
                action,
            )
            .await
    }
}

/// Reads one chunk of a staged checkpoint that a request carries to another node.
///
/// The bounded chunk moves into the request. Return the read's Transfer charge before the request
/// takes its own encoding charge.
pub(super) async fn read_sent_chunk(
    artifact: Arc<StagedArtifact>,
    position: u64,
    length: u64,
) -> Result<Vec<u8>, StepFailure> {
    let chunk = StagedArtifact::read_window(artifact, position, length)
        .await
        .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
    let (payload, room) = chunk
        .try_into_parts()
        .verified("a staged read owns the complete chunk and its charge");
    drop(room);
    Ok(payload)
}

impl SessionServiceImpl {
    /// Asks `node` to take one step of the installation `authority` names.
    pub(super) async fn send_restored_state_action(
        &self,
        node: &ClusterNodeName,
        coordination: &CoordinationIdentity,
        domain: &DomainName,
        authority: &RestoreStateAuthority,
        action: InstallRestoredStateAction,
    ) -> Result<(), StepFailure> {
        let result = self
            .inner
            .interconnect
            .request(
                node,
                InstallRestoredStateRequest {
                    coordination: coordination.clone(),
                    domain: domain.clone(),
                    authority: authority.clone(),
                    action,
                },
            )
            .await
            .map_err(|error| {
                StepFailure::Failed(format!(
                    "failed to send restored state to '{node}': {error:#}"
                ))
            })?;
        result.map_err(|failure| {
            StepFailure::Failed(format!(
                "failed to install restored state on '{node}': {failure}"
            ))
        })
    }
}
