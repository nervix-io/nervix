//! Layer: control plane.
//! Owns: checking a cut's inference identity and writing its descriptor and exact raw values into the
//! node's share.
//! Depends on: typed capture handles, the archive plan, the share and archive records.
//! Must not know: native snapshot encodings, model execution or client framing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "stages one archived inference branch")
)]

use error_stack::{Report, ResultExt as _};
use nervix_backup::{
    ArchiveRecord, InferencerStateDescriptor, SectionContent, SectionDigest, SectionPath,
    StateField,
};
use nervix_execution::Executor;
use nervix_interconnect::{RemoteOperationFailure, RuntimeState};
use nervix_models::{ScheduledDomain, ScheduledNode};

use super::{
    captured_sections::SectionCapture,
    interconnect::{CaptureDomainStateRequest, failed, failure_context},
};
use crate::{
    application::session_service::SessionServiceImpl,
    registry::InferencerArchivePlan,
    runtime::{CapturedBranchState, CapturedBranchStateKind, CapturedInferencer},
};

impl SessionServiceImpl {
    pub(super) async fn stage_inferencer_sections(
        &self,
        executor: &Executor,
        capture: &mut SectionCapture<'_>,
        captured: CapturedBranchState,
        node: &ScheduledNode,
        scheduled: Option<&ScheduledDomain>,
        request: &CaptureDomainStateRequest,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        let domain = &request.domain;
        let placement = captured.placement;
        let Some(plan) = scheduled
            .and_then(|scheduled| InferencerArchivePlan::of_scheduled(node, &scheduled.schedule))
        else {
            return Err(failed(
                domain,
                "the inferencer has no validated archive plan",
            ));
        };
        if placement.state
            != (RuntimeState::Inferencer {
                schema: node.schema_fingerprint,
                model: plan.model,
            })
        {
            return Err(failed(
                domain,
                "the captured inferencer model differs from its scheduled identity",
            ));
        }
        let inferencer = match captured.state {
            CapturedBranchStateKind::Inferencer(inferencer) => inferencer,
            CapturedBranchStateKind::StoredInferencer(checkpoint) => {
                let Some(room) = capture.checkpoint_room(checkpoint.stored_bytes())? else {
                    return Ok(());
                };
                let limit = plan.snapshot_bytes;
                let stored = CapturedInferencer::stored(checkpoint, room, executor, limit)
                    .await
                    .change_context_lazy(|| {
                        failure_context(domain, "the stored inferencer snapshot could not be read")
                    })?;
                let Some(stored) = stored else {
                    return Ok(());
                };
                stored
            }
            _ => {
                return Err(failed(
                    domain,
                    "the captured branch is not inferencer state",
                ));
            }
        };
        let written = inferencer
            .write_values(
                capture.volume(),
                executor,
                plan.bytes_per_branch,
                plan.snapshot_bytes,
            )
            .await
            .change_context_lazy(|| {
                failure_context(domain, "the inferencer tensors could not be staged")
            })?;
        let values = written.part;
        let metadata = written.result;
        if metadata.shapes.as_slice() != plan.shapes() || values.length != plan.bytes_per_branch {
            return Err(failed(
                domain,
                "the captured inferencer tensors differ from their declared shapes",
            ));
        }
        let descriptor = InferencerStateDescriptor {
            domain: domain.clone(),
            entity: placement.identifier,
            unit: placement.unit,
            schema: node.schema_fingerprint,
            model: plan.model,
            branch_fingerprint: captured.branch_fingerprint,
            branch: placement.branch_key.map_fields(StateField::from_remote),
            incarnation: metadata.incarnation,
            revision: metadata.revision,
            shapes: metadata.shapes,
            byte_length: values.length,
            digest: SectionDigest::from_bytes(values.digest),
        };
        let record_path = SectionPath::inferencer_descriptor(
            domain,
            &descriptor.entity,
            descriptor.unit,
            descriptor.branch_fingerprint.as_ref(),
        );
        descriptor
            .validate(record_path.as_str())
            .change_context_lazy(|| {
                failure_context(domain, "the captured inferencer descriptor is invalid")
            })?;
        let values_path = SectionPath::inferencer_tensor_values(
            domain,
            &descriptor.entity,
            descriptor.unit,
            descriptor.branch_fingerprint.as_ref(),
        );
        let bytes = descriptor.encode().change_context_lazy(|| {
            failure_context(domain, "the inferencer descriptor could not be encoded")
        })?;
        capture
            .record(
                executor,
                record_path,
                InferencerStateDescriptor::KIND,
                bytes,
            )
            .await?;
        capture.add(values_path, SectionContent::InferencerTensorValues, values);
        Ok(())
    }
}
