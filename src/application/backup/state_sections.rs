//! Selecting current WASM guest saves and streaming their archive sections one at a time.
//!
//! Layer: control plane.
//! - **Owns.** Checking scheduled guest generations before opening a save's payload, admitting one
//!   save's conversion, and staging its raw bytes and descriptor from the same read of the save.
//! - **Depends on.** Typed runtime checkpoints, the archive format, the executor's memory classes,
//!   and vocabulary identities.
//! - **Must not know.** The runtime's stored key encoding or how the archive reaches a client.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_backup::{ArchiveRecord, SectionContent, SectionPath, StateField, WasmStateDescriptor};
use nervix_execution::{Executor, MemoryClass};
use nervix_interconnect::{
    RemoteOperationFailure, RuntimeState, StatePlacementEnvelope, StateSchema,
};
use nervix_models::{ClusterNodeName, DomainName, NodeRef, PlacedNode, ScheduledDomain};

use super::{
    CaptureSectionKey, CapturedSection,
    interconnect::{CaptureDomainStateRequest, failure_context},
};
use crate::{
    application::session_service::SessionServiceImpl,
    runtime::{
        CapturedGuestSave, RESTORE_STATE_CHUNK_BYTES, SnapshotStagingError, StagedArtifact,
        StagedSnapshotWriter,
    },
};

/// The bulk memory streaming one guest save holds: the segmented checkpoint reader's block and the
/// transfer block, one persisted checkpoint segment each, and the staged writer's output buffer.
fn guest_writer_bytes(executor: &Executor) -> u64 {
    let segment_bytes: u64 = RESTORE_STATE_CHUNK_BYTES.arch_into();
    let segment_blocks_bytes = segment_bytes
        .checked_mul(2)
        .assured("two 64 KiB persisted checkpoint segments fit u64");
    segment_blocks_bytes
        .checked_add(StagedSnapshotWriter::encoding_buffer_bytes(executor))
        .assured("two 64 KiB segments beside a bulk chunk validated to fit u32 fit u64")
}

/// The saves of `captured`, keeping of each branch of each unit only its newest generation. A reset
/// of one branch keeps the generation it replaced until its own commit ends it, and generations
/// only move forward, so the newest one is the generation the branch runs.
fn newest_generation_of_each_branch(
    mut captured: Vec<CapturedGuestSave>,
) -> Vec<CapturedGuestSave> {
    let generation = |save: &CapturedGuestSave| match save.placement.state {
        RuntimeState::WasmProcessor { generation, .. } => Some(generation),
        _ => None,
    };
    captured.sort_by(|left, right| {
        left.placement
            .identifier
            .cmp(&right.placement.identifier)
            .then_with(|| left.placement.unit.cmp(&right.placement.unit))
            .then_with(|| left.branch_fingerprint.cmp(&right.branch_fingerprint))
            .then_with(|| generation(right).cmp(&generation(left)))
    });
    captured.dedup_by(|later, kept| {
        later.placement.identifier == kept.placement.identifier
            && later.placement.unit == kept.placement.unit
            && later.branch_fingerprint == kept.branch_fingerprint
    });
    captured
}

impl SessionServiceImpl {
    /// A save superseded by a scheduled generation never opens its payload. Only one selected save
    /// at a time holds a conversion charge, the descriptor uses the revision returned by the same
    /// read that produced its blob, and a save taken from memory is let go once it is staged.
    pub(super) async fn stage_guest_state_sections(
        &self,
        executor: &Executor,
        captured: Vec<CapturedGuestSave>,
        scheduled: Option<&ScheduledDomain>,
        request: &CaptureDomainStateRequest,
    ) -> Result<Vec<CapturedSection>, Report<RemoteOperationFailure>> {
        let local_node = self.inner.consensus.local_node_id();
        let captured = newest_generation_of_each_branch(captured);
        let mut staged = Vec::new();
        for save in captured {
            nervix_primitives::task::consume_budget().await;
            let Some(node) = archived_node(&save.placement, scheduled, local_node) else {
                continue;
            };
            let RuntimeState::WasmProcessor { schema, generation } = save.placement.state else {
                continue;
            };
            let Some(unit) = node.placement.unit(save.placement.unit) else {
                continue;
            };
            let Some(generations) = unit.wasm_state_generations.as_ref() else {
                continue;
            };
            if !generations.admits(generation) {
                continue;
            }
            let placement = save.placement.clone();
            let branch_fingerprint = save.branch_fingerprint;
            let (blob, revision) = self
                .stage_guest_blob(executor, save, &request.domain)
                .await?;
            let descriptor = WasmStateDescriptor {
                domain: placement.domain.clone(),
                entity: placement.identifier.clone(),
                unit: placement.unit,
                schema,
                branch_fingerprint,
                branch: placement.branch_key.map_fields(StateField::from_remote),
                generation,
                revision,
            };
            let descriptor_path = SectionPath::wasm_state_descriptor(
                &placement.domain,
                &placement.identifier,
                placement.unit,
                branch_fingerprint.as_ref(),
            );
            let descriptor_bytes = descriptor.encode().map_err(|error| {
                error.change_context(failure_context(
                    &request.domain,
                    &format!(
                        "guest descriptor of '{}' could not be encoded",
                        placement.identifier.as_str()
                    ),
                ))
            })?;
            let descriptor_artifact = self
                .stage_captured_section(executor, descriptor_bytes, &request.domain)
                .await
                .map_err(|error| {
                    error.change_context(failure_context(
                        &request.domain,
                        &format!(
                            "guest descriptor of '{}' could not be staged",
                            placement.identifier.as_str()
                        ),
                    ))
                })?;
            staged.push(CapturedSection {
                key: CaptureSectionKey {
                    coordination: request.coordination.clone(),
                    domain: request.domain.clone(),
                    path: descriptor_path.as_str().to_string(),
                },
                content: SectionContent::Record(WasmStateDescriptor::KIND),
                artifact: descriptor_artifact,
            });
            let blob_path = SectionPath::wasm_guest_blob(
                &placement.domain,
                &placement.identifier,
                placement.unit,
                branch_fingerprint.as_ref(),
            );
            staged.push(CapturedSection {
                key: CaptureSectionKey {
                    coordination: request.coordination.clone(),
                    domain: request.domain.clone(),
                    path: blob_path.as_str().to_string(),
                },
                content: SectionContent::WasmGuestBlob,
                artifact: blob,
            });
        }
        Ok(staged)
    }

    async fn stage_guest_blob(
        &self,
        executor: &Executor,
        save: CapturedGuestSave,
        domain: &DomainName,
    ) -> Result<(StagedArtifact, u64), Report<RemoteOperationFailure>> {
        let executor = executor.clone();
        let entity = save.placement.identifier.clone();
        let conversion_bytes = save.conversion_bytes().map_err(|error| {
            error.change_context(failure_context(
                domain,
                &format!("guest save of '{}' could not be inspected", entity.as_str()),
            ))
        })?;
        let conversion = match conversion_bytes {
            Some(bytes) => executor
                .reserve(MemoryClass::RestoreMetadata, bytes)
                .await
                .map_err(|error| {
                    error.change_context(failure_context(
                        domain,
                        &format!("guest save of '{}' could not be admitted", entity.as_str()),
                    ))
                })?,
            None => executor.charge_nothing(MemoryClass::RestoreMetadata),
        };
        let working = executor
            .reserve(MemoryClass::Bulk, guest_writer_bytes(&executor))
            .await
            .map_err(|error| {
                error.change_context(failure_context(
                    domain,
                    &format!("guest save of '{}' could not be admitted", entity.as_str()),
                ))
            })?;
        let writer = self
            .inner
            .runtime
            .try_stage_artifact(save.staged_bytes())
            .await
            .map_err(|error| {
                error.change_context(failure_context(
                    domain,
                    &format!("guest save of '{}' could not be staged", entity.as_str()),
                ))
            })?;
        let interruption = self
            .inner
            .runtime
            .guest_save_capture_interruption(domain, &save.placement.identifier);
        writer
            .encode_artifact_with_result(working, move |output, cancellation| {
                let _conversion = conversion;
                save.write(output, cancellation, interruption)
                    .change_context(SnapshotStagingError::Encode)
            })
            .await
            .map_err(|error| {
                error.change_context(failure_context(
                    domain,
                    &format!("guest save of '{}' could not be staged", entity.as_str()),
                ))
            })
    }
}

/// The scheduled node whose state `placement` captured, when this node is the primary of the unit
/// that state belongs to.
pub(super) fn primary_node<'schedule>(
    placement: &StatePlacementEnvelope,
    scheduled: Option<&'schedule ScheduledDomain>,
    local_node: &ClusterNodeName,
) -> Option<PlacedNode<'schedule>> {
    let identity = NodeRef::new(placement.kind, placement.identifier.clone());
    let node = scheduled?.node(&identity)?;
    let unit = node.placement.unit(placement.unit)?;
    if unit.primary_node.as_ref() != Some(local_node) {
        return None;
    }
    Some(node)
}

/// The scheduled node whose state `placement` captured, when this node archives it: this node is
/// the node's primary, and the state carries the node's committed schema or depends on none.
pub(super) fn archived_node<'schedule>(
    placement: &StatePlacementEnvelope,
    scheduled: Option<&'schedule ScheduledDomain>,
    local_node: &ClusterNodeName,
) -> Option<PlacedNode<'schedule>> {
    let node = primary_node(placement, scheduled, local_node)?;
    if let StateSchema::Fingerprinted(schema) = placement.state.schema()
        && schema != node.node.schema_fingerprint
    {
        return None;
    }
    Some(node)
}

#[cfg(test)]
mod tests {
    use ubyte::ByteUnit;

    use super::*;

    #[test]
    fn a_guest_save_charges_two_checkpoint_segments_beside_the_staged_writer_buffer() {
        let default_chunk = StagedSnapshotWriter::encoding_test_executor(ByteUnit::Kibibyte(64));
        assert_eq!(
            guest_writer_bytes(&default_chunk),
            ByteUnit::Kibibyte(192).as_u64()
        );

        let raised_chunk = StagedSnapshotWriter::encoding_test_executor(ByteUnit::Kibibyte(256));
        assert_eq!(
            guest_writer_bytes(&raised_chunk),
            ByteUnit::Kibibyte(384).as_u64()
        );
    }
}
