//! Archive sections from one stopped relay's immutable checkpoint view.
//!
//! Layer: control plane.
//! - **Owns.** Scalar identity conversion and quota-owned staging of each preserved Arrow group.
//! - **Depends on.** Typed checkpoint readers, current archive contracts and committed placements.
//! - **Must not know.** Database keys, native framing, row decoding or runtime publication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_backup::{
    ArchiveRecord, MATERIALIZED_COLUMNS_BYTES, MATERIALIZED_IDENTITIES_BYTES,
    MaterializedIdentitiesRecord, MaterializedRecordIdentity, MaterializedRelayDescriptor,
    SectionContent, SectionPath, StateField,
};
use nervix_execution::{ChargedBytes, CpuForm, CpuSemaphore, Executor};
use nervix_interconnect::{RemoteOperationFailure, RuntimeState};
use nervix_models::{DomainName, ScheduledDomain};

use super::{
    CaptureSectionKey, CapturedSection,
    interconnect::{CaptureDomainStateRequest, failure_context},
    state_sections::primary_node,
};
use crate::{
    application::session_service::SessionServiceImpl,
    runtime::{CapturedStoredMaterializedRelay, StagedArtifact},
};

impl SessionServiceImpl {
    pub(super) async fn stage_stored_materialized_sections(
        &self,
        executor: &Executor,
        captured: Vec<CapturedStoredMaterializedRelay>,
        scheduled: Option<&ScheduledDomain>,
        request: &CaptureDomainStateRequest,
    ) -> Result<Vec<CapturedSection>, Report<RemoteOperationFailure>> {
        let mut staged = Vec::new();
        for captured in captured {
            nervix_primitives::task::consume_budget().await;
            let placement = captured.placement;
            let local_node = self.inner.consensus.local_node_id();
            let Some(node) = primary_node(&placement, scheduled, local_node) else {
                continue;
            };
            let RuntimeState::MaterializedRelay { .. } = placement.state else {
                continue;
            };
            // The runtime selected only the current schema and START lifetime's stored identity.
            let mut reader = captured
                .checkpoint
                .open(executor)
                .await
                .change_context_lazy(|| {
                    failure_context(&request.domain, "backup state section operation failed")
                })?;
            let header = reader.summary();
            let descriptor = MaterializedRelayDescriptor {
                domain: request.domain.clone(),
                entity: placement.identifier.clone(),
                unit: placement.unit,
                schema: node.node.schema_fingerprint,
                revision: header.revision,
                fence: header.fence,
                branch_generation: header.branch_generation,
                record_count: header.records,
                groups: header.groups,
            };
            let key = |path: SectionPath| CaptureSectionKey {
                coordination: request.coordination.clone(),
                domain: request.domain.clone(),
                path: path.to_string(),
            };
            let bytes = descriptor.encode().change_context_lazy(|| {
                failure_context(&request.domain, "backup state section operation failed")
            })?;
            let artifact = self
                .stage_captured_section(executor, bytes, &request.domain)
                .await?;
            staged.push(CapturedSection {
                key: key(SectionPath::materialized_descriptor(
                    &request.domain,
                    &placement.identifier,
                    placement.unit,
                )),
                content: SectionContent::Record(MaterializedRelayDescriptor::KIND),
                artifact,
            });
            let mut index = 0;
            while let Some(group) = reader
                .next_group(
                    executor,
                    MATERIALIZED_IDENTITIES_BYTES,
                    MATERIALIZED_COLUMNS_BYTES,
                )
                .await
                .change_context_lazy(|| {
                    failure_context(&request.domain, "backup state section operation failed")
                })?
            {
                let charge = executor
                    .reserve(
                        nervix_execution::DataKind::Quiesce,
                        4 * MATERIALIZED_IDENTITIES_BYTES,
                    )
                    .await
                    .change_context_lazy(|| {
                        failure_context(&request.domain, "backup state section operation failed")
                    })?;
                let domain = request.domain.clone();
                let entity = placement.identifier.clone();
                let bytes = executor
                    .run(
                        CpuForm::Behind(CpuSemaphore::Control),
                        charge,
                        move |charge, cancellation| {
                            let mut identities = Vec::with_capacity(group.identities.len());
                            for (branch, watermarks) in group.identities {
                                cancellation.check().change_context(
                                    nervix_backup::ArchiveWriteError::Encode {
                                        kind: MaterializedIdentitiesRecord::KIND,
                                    },
                                )?;
                                identities.push(MaterializedRecordIdentity {
                                    branch: branch.map_fields(StateField::from_remote),
                                    watermarks,
                                });
                            }
                            let bytes = MaterializedIdentitiesRecord {
                                domain,
                                entity,
                                unit: placement.unit,
                                group: index,
                                identities,
                            }
                            .encode()?;
                            Ok::<_, Report<nervix_backup::ArchiveWriteError>>(
                                ChargedBytes::from_owned(bytes, charge),
                            )
                        },
                    )
                    .await
                    .change_context_lazy(|| {
                        failure_context(&request.domain, "backup state section operation failed")
                    })?
                    .map_err(|error: Report<nervix_backup::ArchiveWriteError>| {
                        error.change_context(failure_context(
                            &request.domain,
                            "backup state section operation failed",
                        ))
                    })?;
                let artifact = self
                    .stage_materialized_section(bytes, &request.domain)
                    .await?;
                staged.push(CapturedSection {
                    key: key(SectionPath::materialized_identities(
                        &request.domain,
                        &placement.identifier,
                        placement.unit,
                        index,
                    )),
                    content: SectionContent::Record(MaterializedIdentitiesRecord::KIND),
                    artifact,
                });
                let artifact = self
                    .stage_materialized_section(group.columns, &request.domain)
                    .await?;
                staged.push(CapturedSection {
                    key: key(SectionPath::materialized_columns(
                        &request.domain,
                        &placement.identifier,
                        placement.unit,
                        index,
                    )),
                    content: SectionContent::MaterializedColumns,
                    artifact,
                });
                index += 1;
            }
        }
        Ok(staged)
    }

    async fn stage_materialized_section(
        &self,
        bytes: ChargedBytes,
        domain: &DomainName,
    ) -> Result<StagedArtifact, Report<RemoteOperationFailure>> {
        let mut writer = self
            .inner
            .runtime
            .try_stage_artifact(u64::try_from(bytes.len()).verified("bounded group bytes fit"))
            .await
            .change_context_lazy(|| {
                failure_context(domain, "backup state section operation failed")
            })?;
        writer.write_chunk(bytes).await.change_context_lazy(|| {
            failure_context(domain, "backup state section operation failed")
        })?;
        writer.finish_artifact().await.change_context_lazy(|| {
            failure_context(domain, "backup state section operation failed")
        })
    }
}
