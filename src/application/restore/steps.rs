//! Applying one step of a restore.
//!
//! Layer: control plane.
//!
//! - **Owns.** Applying each step of a planned restore and recording it: importing the users,
//!   creating a domain stopped with its declared resources and making it usable on every node,
//!   importing each completed resource version under its archived number, and applying the domain's
//!   models as one batch under the lease the restore holds on the domain, then installing compatible
//!   archived runtime checkpoints under the restored schedule.
//! - **Depends on.** Consensus restore steps, resource version imports, the direct model batch,
//!   the verified archive description, and the planned restore.
//! - **Must not know.** Archive record encoding, client transport, or how the restore was planned.
//!
//! A step whose consensus record exists is never applied again; a step's own effects are either
//! recorded with it in one consensus command, or idempotent under the identity the restore gives
//! them, so a step an earlier attempt applied without recording is completed rather than repeated.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_backup::DescribedRuntimeState;
use nervix_consensus::{CommandExecution, ConsensusError, RestoreStepEffect};
use nervix_execution::Executor;
use nervix_interconnect::{RuntimeState, StatePlacementEnvelope, backup::RestoreStateInventory};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeName, ClusterSchedule, CoordinationIdentity, DomainName,
    ModelKind, NodeRef, ResourceId, ResourceUploadIdentity, ResourceUploadKey, RestoreState,
    RestoreStateAuthority, RestoreStep, SchemaFingerprint, UserName,
};
use nervix_primitives::sync::Arc;

use super::{
    branch_state::BranchStateRestoreError,
    materialized::ArchivedMaterializedUnit,
    partitions::{RegroupedLifecycle, RestoredPartitions},
    prepare::{RestoredParametrizations, VerifiedArchive, create_statements},
    runner::{RestoreSteps, StepFailure},
};
use crate::{
    application::{
        backup::{
            interconnect::{InstallRestoredStateAction, InstallRestoredStateRequest},
            restore_storage::RestoredStateSource,
        },
        resource::ImportedResourceVersion,
        session_service::SessionServiceImpl,
    },
    registry::{PlannedDomain, RestorePlan, deduplicator_skip_reason},
    runtime::{
        RESTORE_STATE_CHUNK_BYTES, RESTORE_STATE_WORKING_BYTES, RestoredRuntimeState,
        StagedArtifact,
    },
};

/// What restoring the regrouped state of one domain's divided entities reads.
struct RegroupedState<'a> {
    domain: &'a PlannedDomain,
    archive: &'a VerifiedArchive,
    authority: &'a RestoreStateAuthority,
    scheduled: &'a nervix_models::ScheduledDomain,
    partitions: &'a RestoredPartitions<'a>,
}

/// Every archived branch lifecycle of one divided entity, with the archive length they take.
#[derive(Default)]
struct ArchivedLifecycles {
    records: Vec<nervix_backup::BranchLifecycleRecord>,
    length: u64,
}

/// One attempt to install a restored domain's state: the authority its checkpoints are staged
/// under, the schedule they are staged for, and what each node holds of them so far.
struct StateInstallation {
    authority: RestoreStateAuthority,
    schedule: ClusterSchedule,
    inventories: std::collections::BTreeMap<ClusterNodeName, RestoreStateInventory>,
}

/// A state installation that stopped at an archived keyspace whose keys found no room.
struct InterruptedInstallation {
    installation: StateInstallation,
    /// The archived state the installation goes on with: every one before it is staged.
    next: usize,
}

/// What a run of a restore's steps takes over from one that ended for want of room, and what it
/// leaves to the next when it ends so itself. All of it is the first step's the run applies, the one
/// that found no room.
#[derive(Default)]
pub(super) struct StepResumption {
    /// Draws restore metadata from the room the restore waited for.
    pub(super) room: Option<Executor>,
    installation: Option<InterruptedInstallation>,
}

/// The steps of one admitted restore, taking effect in consensus and the stores this leader
/// writes.
pub(super) struct ServerRestoreSteps<'a> {
    pub(super) service: &'a SessionServiceImpl,
    pub(super) execution: &'a CommandExecution,
    pub(super) plan: &'a RestorePlan,
    pub(super) archive: &'a VerifiedArchive,
    pub(super) state: RestoreState,
    pub(super) resumption: StepResumption,
}

impl RestoreSteps for ServerRestoreSteps<'_> {
    async fn apply(&mut self, step: &RestoreStep) -> Result<(), StepFailure> {
        #[cfg(feature = "testing")]
        self.service
            .inner
            .runtime
            .pause_restore_step_if_armed(self.service.inner.consensus.local_node_id(), step)
            .await;
        self.service
            .apply_restore_step(
                self.execution,
                self.plan,
                step,
                self.archive,
                self.state,
                &mut self.resumption,
            )
            .await
    }
}

/// The upload identity a restore imports `id` under for `owner`. It is derived from the version's
/// number alone, so every attempt of one restore imports a version under the same identity.
pub(in crate::application) fn restored_upload_key(
    owner: &UserName,
    id: &ResourceId,
) -> ResourceUploadKey {
    let identity = ResourceUploadIdentity::parse(format!("restore-v{}", id.version))
        .assured("'restore-v' and decimal digits satisfy the upload identity grammar");
    ResourceUploadKey::new(
        owner.clone(),
        id.domain.clone(),
        id.identifier.clone(),
        identity,
    )
}

/// An archived branch key as the typed runtime fields a restored placement names.
pub(super) fn remote_branch_key(
    branch: &nervix_models::BranchKeyFields<nervix_backup::StateField>,
) -> nervix_models::RemoteBranchKey {
    branch
        .clone()
        .map_fields(nervix_backup::StateField::into_remote)
}

/// Reads one chunk of a staged checkpoint that a request carries to another node.
///
/// The chunk's charge goes back before the request is sent: encoding the request waits for bulk
/// memory of its own, and never waits for it while the chunk holds part of the class.
pub(super) async fn read_sent_chunk(
    artifact: Arc<StagedArtifact>,
    position: u64,
    length: u64,
) -> Result<Vec<u8>, StepFailure> {
    let chunk = StagedArtifact::read_window(artifact, position, length)
        .await
        .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
    let (bytes, charge) = chunk
        .try_into_parts()
        .verified("the file reader returns one owned chunk");
    drop(charge);
    Ok(bytes)
}

/// The planned domain restored under `target`.
fn planned_domain<'plan>(
    plan: &'plan RestorePlan,
    target: &DomainName,
) -> Result<&'plan PlannedDomain, StepFailure> {
    let Some(domain) = plan.domains.get(target) else {
        return Err(StepFailure::Failed(format!(
            "the restore's plan holds no domain '{target}'"
        )));
    };
    Ok(domain)
}

impl SessionServiceImpl {
    /// Applies `step` of the restore `execution` records, and records it. A step that installs state
    /// goes on with what `resumption` holds, and leaves its installation there when a keyspace it
    /// converts finds no room.
    async fn apply_restore_step(
        &self,
        execution: &CommandExecution,
        plan: &RestorePlan,
        step: &RestoreStep,
        archive: &VerifiedArchive,
        state: RestoreState,
        resumption: &mut StepResumption,
    ) -> Result<(), StepFailure> {
        match step {
            RestoreStep::Users => {
                let Some(users) = &plan.users else {
                    return Err(StepFailure::Failed(
                        "the restore's plan imports no users".to_string(),
                    ));
                };
                let effect = RestoreStepEffect::Users {
                    users: users.users.clone(),
                    policy: users.policy,
                };
                self.record_restore_step(execution, step, effect).await
            }
            RestoreStep::CreateDomain(target) => {
                let domain = planned_domain(plan, target)?;
                let effect = RestoreStepEffect::Domain {
                    state: Box::new(domain.state.clone()),
                    resources: domain.resources.clone(),
                };
                self.record_restore_step(execution, step, effect).await?;
                self.make_restored_domain_usable(target).await
            }
            RestoreStep::ImportResources(target) => {
                let domain = planned_domain(plan, target)?;
                self.import_restored_versions(execution, domain, archive)
                    .await?;
                self.record_restore_step(execution, step, RestoreStepEffect::Completion)
                    .await
            }
            RestoreStep::ApplyModels(target) => {
                let domain = planned_domain(plan, target)?;
                self.apply_restored_models(execution, domain, archive)
                    .await?;
                let authority = self
                    .install_restored_state(execution, domain, archive, state, resumption)
                    .await?;
                self.record_restore_step(
                    execution,
                    step,
                    RestoreStepEffect::InstalledState {
                        authority,
                        clock: domain.activation.clock.clone(),
                    },
                )
                .await
            }
        }
    }

    /// Begins installing `domain`'s state under a new fenced generation, for the schedule its models
    /// published.
    async fn begin_state_installation(
        &self,
        execution: &CommandExecution,
        domain: &PlannedDomain,
    ) -> Result<StateInstallation, StepFailure> {
        let authority = match self
            .inner
            .consensus
            .begin_restore_state_installation(execution.reference.clone(), domain.target.clone())
            .await
        {
            Ok(authority) => authority,
            Err(error) => return Err(self.consensus_step_failure(&error).await),
        };
        let mut nodes = self.inner.cluster.live_node_ids().await;
        nodes.push(self.inner.consensus.local_node_id().clone());
        let inventories = nodes
            .into_iter()
            .map(|node| (node, RestoreStateInventory::default()))
            .collect::<std::collections::BTreeMap<_, _>>();
        let schedule = self.inner.consensus.current_schedule().await;
        Ok(StateInstallation {
            authority,
            schedule,
            inventories,
        })
    }

    /// Installs state only after models have published their new stopped-domain schedule. A
    /// retry stages a new fenced generation and replaces the complete stopped-domain set.
    ///
    /// The keyspaces converted on the way take their restore metadata from the room `resumption`
    /// holds, when the restore waited for that, and from what the class has free otherwise. One that
    /// finds no room leaves the installation in `resumption`, and the step goes on from that
    /// keyspace once the restore waited for its room: what is staged stays staged.
    async fn install_restored_state(
        &self,
        execution: &CommandExecution,
        domain: &PlannedDomain,
        archive: &VerifiedArchive,
        state: RestoreState,
        resumption: &mut StepResumption,
    ) -> Result<RestoreStateAuthority, StepFailure> {
        struct RestoredStateSection {
            reference: NodeRef,
            unit: nervix_models::Unit,
            schema: SchemaFingerprint,
            branch_fingerprint: Option<BranchKeyFingerprint>,
            branch_key: nervix_models::RemoteBranchKey,
            runtime_state: RuntimeState,
            revision: u64,
        }

        let StepResumption { room, installation } = std::mem::take(resumption);
        let conversions = match room {
            Some(room) => room,
            None => archive.conversions().clone(),
        };
        let room = archive.conversion_room(conversions);
        let (installation, resumed_at) = match installation {
            Some(interrupted) => (interrupted.installation, Some(interrupted.next)),
            None => (
                self.begin_state_installation(execution, domain).await?,
                None,
            ),
        };
        let StateInstallation {
            authority,
            schedule,
            mut inventories,
        } = installation;
        let scheduled = schedule.domain(&domain.target);
        // Planning checked these keys against the schedule it planned; the published schedule is
        // the one installation stages under, so no key it would not route is staged.
        if state != RestoreState::ConfigurationOnly
            && let Some(scheduled) = scheduled
        {
            archive
                .validate_branch_keys(&domain.source, scheduled)
                .await
                .map_err(|refusal| StepFailure::Failed(format!("{refusal:#}")))?;
        }
        let mut lifecycles = Vec::new();
        for archived in archive.states_for(&domain.source) {
            if let DescribedRuntimeState::BranchLifecycle { lifecycle, .. } = archived {
                lifecycles.push(lifecycle);
            }
        }
        // A parametrizer's partitions divide some entities: their archived state is restored in the
        // unit the restored count places each key in, whichever unit archived it.
        let partitions = scheduled
            .map(|scheduled| RestoredPartitions::of(scheduled, archive.states_for(&domain.source)))
            .transpose()
            .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
        // Stage lifecycle before guest saves; the published generation contains both at once.
        for first_lifecycle in [true, false] {
            nervix_primitives::task::consume_budget().await;
            if state == RestoreState::ConfigurationOnly {
                break;
            }
            // An installation stops only at a keyspace, once its regrouped state is staged.
            if resumed_at.is_none()
                && let (Some(partitions), Some(scheduled)) = (partitions.as_ref(), scheduled)
            {
                let regrouped = RegroupedState {
                    domain,
                    archive,
                    authority: &authority,
                    scheduled,
                    partitions,
                };
                if first_lifecycle {
                    self.install_regrouped_lifecycles(&regrouped, &mut inventories)
                        .await?;
                } else {
                    self.install_regrouped_materialized(&regrouped, &mut inventories)
                        .await?;
                }
            }
            for (index, archived) in archive.states_for(&domain.source).iter().enumerate() {
                nervix_primitives::task::consume_budget().await;
                let is_lifecycle =
                    matches!(archived, DescribedRuntimeState::BranchLifecycle { .. });
                if is_lifecycle != first_lifecycle {
                    continue;
                }
                // Lifecycles are staged before any other state, so an installation that stopped at
                // a keyspace staged every one of them, and every other state before the keyspace.
                if let Some(next) = resumed_at
                    && (is_lifecycle || index < next)
                {
                    continue;
                }
                let RestoredStateSection {
                    reference,
                    unit,
                    schema,
                    branch_fingerprint,
                    branch_key,
                    runtime_state,
                    revision,
                } = match archived {
                    DescribedRuntimeState::Inferencer { descriptor, .. } => RestoredStateSection {
                        reference: NodeRef::new(ModelKind::Inferencer, descriptor.entity.clone()),
                        unit: descriptor.unit,
                        schema: descriptor.schema,
                        branch_fingerprint: descriptor.branch_fingerprint,
                        branch_key: remote_branch_key(&descriptor.branch),
                        runtime_state: RuntimeState::Inferencer {
                            schema: descriptor.schema,
                            model: descriptor.model,
                        },
                        revision: descriptor.revision,
                    },
                    DescribedRuntimeState::BranchLifecycle { lifecycle, .. } => {
                        RestoredStateSection {
                            reference: NodeRef::new(lifecycle.owner_kind, lifecycle.entity.clone()),
                            unit: lifecycle.unit,
                            schema: lifecycle.schema,
                            branch_fingerprint: None,
                            branch_key: nervix_models::RemoteBranchKey::Unparametrized,
                            runtime_state: RuntimeState::BranchLru {
                                schema: lifecycle.schema,
                            },
                            revision: lifecycle.revision,
                        }
                    }
                    DescribedRuntimeState::KafkaOffsets { offsets, .. } => {
                        if state == RestoreState::WithoutSourceOffsets {
                            continue;
                        }
                        RestoredStateSection {
                            reference: NodeRef::new(ModelKind::Ingestor, offsets.entity.clone()),
                            unit: offsets.unit,
                            schema: offsets.schema,
                            branch_fingerprint: None,
                            branch_key: nervix_models::RemoteBranchKey::Unparametrized,
                            runtime_state: RuntimeState::KafkaOffset,
                            revision: offsets.revision,
                        }
                    }
                    DescribedRuntimeState::Materialized { descriptor, .. } => {
                        let reference = NodeRef::new(ModelKind::Relay, descriptor.entity.clone());
                        RestoredStateSection {
                            reference,
                            unit: descriptor.unit,
                            schema: descriptor.schema,
                            branch_fingerprint: None,
                            branch_key: nervix_models::RemoteBranchKey::Unparametrized,
                            runtime_state: RuntimeState::MaterializedRelay {
                                schema: descriptor
                                    .schema
                                    .materialized_at(domain.state.start_version),
                            },
                            revision: descriptor.revision,
                        }
                    }
                    DescribedRuntimeState::Deduplicator { descriptor, .. } => {
                        RestoredStateSection {
                            reference: NodeRef::new(
                                ModelKind::Deduplicator,
                                descriptor.entity.clone(),
                            ),
                            unit: descriptor.unit,
                            schema: descriptor.schema,
                            branch_fingerprint: descriptor.branch_fingerprint,
                            branch_key: remote_branch_key(&descriptor.branch),
                            runtime_state: RuntimeState::Deduplicator {
                                schema: descriptor.schema,
                            },
                            revision: descriptor.revision,
                        }
                    }
                    DescribedRuntimeState::Window { descriptor, .. } => RestoredStateSection {
                        reference: NodeRef::new(
                            ModelKind::WindowProcessor,
                            descriptor.entity.clone(),
                        ),
                        unit: descriptor.unit,
                        schema: descriptor.schema,
                        branch_fingerprint: descriptor.branch_fingerprint,
                        branch_key: remote_branch_key(&descriptor.branch),
                        runtime_state: RuntimeState::WindowProcessor {
                            schema: descriptor.schema,
                        },
                        revision: descriptor.revision,
                    },
                    DescribedRuntimeState::Wasm { descriptor, .. } => RestoredStateSection {
                        reference: NodeRef::new(
                            ModelKind::WasmProcessor,
                            descriptor.entity.clone(),
                        ),
                        unit: descriptor.unit,
                        schema: descriptor.schema,
                        branch_fingerprint: descriptor.branch_fingerprint,
                        branch_key: remote_branch_key(&descriptor.branch),
                        runtime_state: RuntimeState::WasmProcessor {
                            schema: descriptor.schema,
                            generation: descriptor.generation,
                        },
                        revision: descriptor.revision,
                    },
                };
                let Some(node) = scheduled.and_then(|scheduled| scheduled.node(&reference)) else {
                    tracing::warn!(domain = %domain.target, entity = %reference.identifier, "skipped state for an entity absent from the restored schedule");
                    continue;
                };
                let unit = match partitions.as_ref() {
                    Some(partitions) => {
                        let regrouped_kind = matches!(
                            archived,
                            DescribedRuntimeState::BranchLifecycle { .. }
                                | DescribedRuntimeState::Materialized { .. }
                        );
                        if regrouped_kind && partitions.divided(&reference).is_some() {
                            // Restored per unit of the restored count, before or after this pass.
                            continue;
                        }
                        let Some(unit) = partitions.section_unit(
                            &reference,
                            unit,
                            branch_fingerprint.as_ref(),
                            branch_key.inherited_origin(),
                        ) else {
                            tracing::debug!(domain = %domain.target, entity = %reference.identifier, "skipped a key's state that a copy in the key's own unit supersedes");
                            continue;
                        };
                        unit
                    }
                    None => unit,
                };
                let Some(placed_unit) = node.placement.unit(unit) else {
                    tracing::warn!(domain = %domain.target, entity = %reference.identifier, "skipped state for a unit absent from the restored schedule");
                    continue;
                };
                if schema != node.node.schema_fingerprint {
                    tracing::warn!(domain = %domain.target, entity = %reference.identifier, "skipped state with a mismatched schema fingerprint");
                    continue;
                }
                let runtime_state = match runtime_state {
                    RuntimeState::WasmProcessor { schema, .. } => {
                        let Some(generations) = placed_unit.wasm_state_generations.as_ref() else {
                            return Err(StepFailure::Failed(format!(
                                "restored WASM processor '{}' has no published state generation",
                                reference.identifier
                            )));
                        };
                        RuntimeState::WasmProcessor {
                            schema,
                            generation: generations.of_branch(branch_fingerprint.as_ref()),
                        }
                    }
                    state => state,
                };
                let (artifact, offset, length, digest) = match archived {
                    DescribedRuntimeState::Inferencer {
                        descriptor, values, ..
                    } => {
                        let artifact = Arc::new(
                            super::inferencer::prepare_inferencer_checkpoint(
                                &self.inner.runtime,
                                archive,
                                descriptor,
                                values,
                                scheduled,
                                &lifecycles,
                            )
                            .await
                            .map_err(|error| {
                                match StepFailure::converting(error) {
                                    StepFailure::Failed(reason) => StepFailure::Failed(format!(
                                        "inferencer '{}': {reason}",
                                        descriptor.entity,
                                    )),
                                    other => other,
                                }
                            })?,
                        );
                        let length = artifact.length();
                        let digest = artifact.digest();
                        (artifact, 0, length, digest)
                    }
                    DescribedRuntimeState::Wasm { guest, .. } => (
                        archive.artifact(),
                        guest.offset,
                        guest.length,
                        *guest.digest.as_bytes(),
                    ),
                    DescribedRuntimeState::Materialized {
                        descriptor, groups, ..
                    } => {
                        let Some(schema) = domain.materialized_schemas.get(&descriptor.entity)
                        else {
                            continue;
                        };
                        let Some(scheduled) = scheduled else {
                            continue;
                        };
                        let declarations =
                            RestoredParametrizations::of(&scheduled.schedule, &reference)
                                .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
                        let artifact = Arc::new(
                            super::materialized::convert_materialized_checkpoint(
                                &self.inner.runtime,
                                archive,
                                descriptor,
                                groups,
                                schema.clone(),
                                Arc::new(declarations),
                            )
                            .await
                            .map_err(StepFailure::converting)?,
                        );
                        let length = artifact.length();
                        let digest = artifact.digest();
                        (artifact, 0, length, digest)
                    }
                    DescribedRuntimeState::BranchLifecycle { .. }
                    | DescribedRuntimeState::KafkaOffsets { .. } => {
                        let artifact = archive
                            .stage_native_checkpoint(&self.inner.runtime, &domain.source, index)
                            .await
                            .map_err(StepFailure::converting)?;
                        let length = artifact.length();
                        let digest = artifact.digest();
                        (artifact, 0, length, digest)
                    }
                    DescribedRuntimeState::Deduplicator {
                        descriptor, groups, ..
                    } => {
                        let Some(key_schema) =
                            domain.branch_state_schemas.deduplicator(&descriptor.entity)
                        else {
                            continue;
                        };
                        if let Some(reason) =
                            deduplicator_skip_reason(descriptor, lifecycles.iter().copied())
                        {
                            tracing::warn!(
                                domain = %domain.target,
                                entity = %descriptor.entity,
                                reason,
                                "skipped archived deduplicator state"
                            );
                            continue;
                        }
                        #[cfg(feature = "testing")]
                        self.inner
                            .runtime
                            .pause_restore_branch_state_conversion_if_armed(&domain.target)
                            .await;
                        let converted = super::branch_state::prepare_deduplicator_checkpoint(
                            &self.inner.runtime,
                            archive,
                            &room,
                            descriptor,
                            groups,
                            key_schema,
                            super::branch_state::RestoreAdmissionPolicy::new(
                                &self.inner.operational.control_plane,
                            ),
                        )
                        .await;
                        let artifact = match converted {
                            Ok(artifact) => Arc::new(artifact),
                            Err(error) => {
                                let Some(missing) = BranchStateRestoreError::missing_room(&error)
                                else {
                                    return Err(StepFailure::Failed(format!("{error:#}")));
                                };
                                resumption.installation = Some(InterruptedInstallation {
                                    installation: StateInstallation {
                                        authority,
                                        schedule,
                                        inventories,
                                    },
                                    next: index,
                                });
                                return Err(StepFailure::MissingRoom { room: missing });
                            }
                        };
                        let length = artifact.length();
                        let digest = artifact.digest();
                        (artifact, 0, length, digest)
                    }
                    DescribedRuntimeState::Window {
                        descriptor, groups, ..
                    } => {
                        let Some(window_schemas) =
                            domain.branch_state_schemas.window(&descriptor.entity)
                        else {
                            continue;
                        };
                        if let Some(skip) =
                            window_schemas.skip_of(descriptor, lifecycles.iter().copied())
                        {
                            tracing::warn!(
                                domain = %domain.target,
                                entity = %descriptor.entity,
                                reason = skip.reason(),
                                "skipped archived window state"
                            );
                            continue;
                        }
                        #[cfg(feature = "testing")]
                        self.inner
                            .runtime
                            .pause_restore_branch_state_conversion_if_armed(&domain.target)
                            .await;
                        let artifact = Arc::new(
                            super::branch_state::prepare_window_checkpoint(
                                &self.inner.runtime,
                                archive,
                                &room,
                                descriptor,
                                groups,
                                window_schemas,
                                super::branch_state::RestoreAdmissionPolicy::new(
                                    &self.inner.operational.control_plane,
                                ),
                            )
                            .await
                            .map_err(StepFailure::converting)?,
                        );
                        let length = artifact.length();
                        let digest = artifact.digest();
                        (artifact, 0, length, digest)
                    }
                };
                let checkpoint = RestoredRuntimeState {
                    placement: StatePlacementEnvelope {
                        domain: domain.target.clone(),
                        state: runtime_state,
                        kind: reference.kind,
                        identifier: reference.identifier,
                        unit,
                        branch_key,
                    },
                    branch_fingerprint,
                    revision,
                    length,
                    digest,
                };
                self.install_restored_checkpoint_on_assigned(
                    &mut inventories,
                    &placed_unit.assigned_nodes,
                    &authority,
                    &checkpoint,
                    &artifact,
                    offset,
                )
                .await?;
            }
        }
        // Every keyspace is converted, so their room goes back before the nodes publish.
        drop(room);
        // No published checkpoint changes until every compatible section has staged successfully.
        let local = self.inner.consensus.local_node_id().clone();
        let local_inventory = inventories
            .remove(&local)
            .verified("the coordinator is an installation target");
        for (node, inventory) in std::iter::once((local, local_inventory)).chain(inventories) {
            nervix_primitives::task::consume_budget().await;
            if &node == self.inner.consensus.local_node_id() {
                self.publish_restored_state_generation(&domain.target, &authority, inventory)
                    .await
                    .map_err(|failure| StepFailure::Failed(format!("{failure:#}")))?;
            } else {
                let coordination = self
                    .inner
                    .interconnect
                    .next_coordination_identity()
                    .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
                self.send_restored_state_action(
                    &node,
                    &coordination,
                    &domain.target,
                    &authority,
                    InstallRestoredStateAction::Publish { inventory },
                )
                .await?;
            }
        }
        Ok(authority)
    }

    /// Installs `checkpoint`, staged in `artifact` from `offset`, on every node `assigned` names,
    /// counting it in each node's inventory.
    async fn install_restored_checkpoint_on_assigned(
        &self,
        inventories: &mut std::collections::BTreeMap<ClusterNodeName, RestoreStateInventory>,
        assigned: &[ClusterNodeName],
        authority: &RestoreStateAuthority,
        checkpoint: &RestoredRuntimeState,
        artifact: &Arc<StagedArtifact>,
        offset: u64,
    ) -> Result<(), StepFailure> {
        for owner_or_replica in assigned {
            nervix_primitives::task::consume_budget().await;
            let inventory = inventories.entry(owner_or_replica.clone()).or_default();
            inventory.checkpoints = inventory.checkpoints.checked_add(1).ok_or_else(|| {
                StepFailure::Failed("restore checkpoint count exceeds address space".to_string())
            })?;
            inventory.payload_bytes = inventory
                .payload_bytes
                .checked_add(checkpoint.length)
                .ok_or_else(|| {
                    StepFailure::Failed("restore state length exceeds address space".to_string())
                })?;
            self.install_restored_checkpoint_on(
                owner_or_replica,
                authority,
                checkpoint.clone(),
                artifact.clone(),
                offset,
            )
            .await?;
        }
        Ok(())
    }

    /// Installs, for every entity a parametrizer's partitions divide, one branch lifecycle per unit
    /// of the restored count: every archived entry whose key that unit owns, from whichever unit
    /// archived it.
    async fn install_regrouped_lifecycles(
        &self,
        regrouped: &RegroupedState<'_>,
        inventories: &mut std::collections::BTreeMap<ClusterNodeName, RestoreStateInventory>,
    ) -> Result<(), StepFailure> {
        let mut entities = std::collections::BTreeMap::<NodeRef, ArchivedLifecycles>::new();
        for archived in regrouped.archive.states_for(&regrouped.domain.source) {
            let DescribedRuntimeState::BranchLifecycle { lifecycle, record } = archived else {
                continue;
            };
            let reference = NodeRef::new(lifecycle.owner_kind, lifecycle.entity.clone());
            let Some(node) = regrouped.partitions.divided(&reference) else {
                continue;
            };
            if lifecycle.schema != node.node.schema_fingerprint {
                tracing::warn!(domain = %regrouped.domain.target, entity = %reference.identifier, "skipped state with a mismatched schema fingerprint");
                continue;
            }
            let entity = entities.entry(reference).or_default();
            entity.records.push(lifecycle.clone());
            entity.length = entity.length.checked_add(record.length).ok_or_else(|| {
                StepFailure::Failed("restore state length exceeds address space".to_string())
            })?;
        }
        for (reference, archived) in entities {
            nervix_primitives::task::consume_budget().await;
            let node = regrouped
                .partitions
                .divided(&reference)
                .verified("only entities a parametrizer's partitions divide were gathered");
            // A unit's regrouped lifecycle holds entries of the entity's archived lifecycles, whose
            // native form takes no more than this bound for all of them together.
            let entries = archived.length.checked_mul(8).ok_or_else(|| {
                StepFailure::Failed("restore state length exceeds address space".to_string())
            })?;
            let maximum = entries
                .checked_add(RESTORE_STATE_WORKING_BYTES)
                .ok_or_else(|| {
                    StepFailure::Failed("restore state length exceeds address space".to_string())
                })?;
            let units = RegroupedLifecycle::regroup(node, archived.records)
                .await
                .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
            for lifecycle in units {
                nervix_primitives::task::consume_budget().await;
                let Some(placed_unit) = node.placement.unit(lifecycle.unit) else {
                    continue;
                };
                let artifact = lifecycle
                    .stage(
                        &self.inner.runtime,
                        regrouped.archive.conversions(),
                        &reference.identifier,
                        maximum,
                    )
                    .await
                    .map_err(StepFailure::converting)?;
                let checkpoint = RestoredRuntimeState {
                    placement: StatePlacementEnvelope {
                        domain: regrouped.domain.target.clone(),
                        state: RuntimeState::BranchLru {
                            schema: lifecycle.schema,
                        },
                        kind: reference.kind,
                        identifier: reference.identifier.clone(),
                        unit: lifecycle.unit,
                        branch_key: nervix_models::RemoteBranchKey::Unparametrized,
                    },
                    branch_fingerprint: None,
                    revision: lifecycle.revision,
                    length: artifact.length(),
                    digest: artifact.digest(),
                };
                self.install_restored_checkpoint_on_assigned(
                    inventories,
                    &placed_unit.assigned_nodes,
                    regrouped.authority,
                    &checkpoint,
                    &artifact,
                    0,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Installs, for every materialized relay a parametrizer's partitions divide, one checkpoint
    /// per unit of the restored count: every archived row whose key that unit owns, from whichever
    /// unit archived it.
    async fn install_regrouped_materialized(
        &self,
        regrouped: &RegroupedState<'_>,
        inventories: &mut std::collections::BTreeMap<ClusterNodeName, RestoreStateInventory>,
    ) -> Result<(), StepFailure> {
        let relays = ArchivedMaterializedUnit::of_divided_relays(
            regrouped.archive.states_for(&regrouped.domain.source),
            regrouped.partitions,
        );
        for (reference, mut archived) in relays {
            nervix_primitives::task::consume_budget().await;
            let node = regrouped
                .partitions
                .divided(&reference)
                .verified("only relays a parametrizer's partitions divide were gathered");
            let Some(schema) = regrouped
                .domain
                .materialized_schemas
                .get(&reference.identifier)
            else {
                continue;
            };
            let declarations = Arc::new(
                RestoredParametrizations::of(&regrouped.scheduled.schedule, &reference)
                    .map_err(|error| StepFailure::Failed(format!("{error:#}")))?,
            );
            let mut revision = 0_u64;
            let mut stored_schema = None;
            for source in &archived {
                revision = revision.max(source.descriptor.revision);
                stored_schema = Some(source.descriptor.schema);
            }
            let Some(stored_schema) = stored_schema else {
                continue;
            };
            for (unit, placed_unit) in &node.placement.units {
                nervix_primitives::task::consume_budget().await;
                // The unit's own archived rows come first, so a key archived twice keeps them.
                archived.sort_by_key(|source| source.descriptor.unit != *unit);
                let artifact = super::materialized::regroup_materialized_checkpoint(
                    &self.inner.runtime,
                    regrouped.archive,
                    &archived,
                    *unit,
                    node,
                    schema.clone(),
                    declarations.clone(),
                )
                .await
                .map_err(StepFailure::converting)?;
                let Some(artifact) = artifact else {
                    continue;
                };
                let artifact = Arc::new(artifact);
                let checkpoint = RestoredRuntimeState {
                    placement: StatePlacementEnvelope {
                        domain: regrouped.domain.target.clone(),
                        state: RuntimeState::MaterializedRelay {
                            schema: stored_schema
                                .materialized_at(regrouped.domain.state.start_version),
                        },
                        kind: reference.kind,
                        identifier: reference.identifier.clone(),
                        unit: *unit,
                        branch_key: nervix_models::RemoteBranchKey::Unparametrized,
                    },
                    branch_fingerprint: None,
                    revision,
                    length: artifact.length(),
                    digest: artifact.digest(),
                };
                self.install_restored_checkpoint_on_assigned(
                    inventories,
                    &placed_unit.assigned_nodes,
                    regrouped.authority,
                    &checkpoint,
                    &artifact,
                    0,
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn install_restored_checkpoint_on(
        &self,
        node: &ClusterNodeName,
        authority: &RestoreStateAuthority,
        checkpoint: RestoredRuntimeState,
        artifact: Arc<StagedArtifact>,
        source_offset: u64,
    ) -> Result<(), StepFailure> {
        if node == self.inner.consensus.local_node_id() {
            return self
                .stage_restored_state_checkpoint(
                    authority,
                    checkpoint,
                    RestoredStateSource::Archive {
                        artifact,
                        offset: source_offset,
                    },
                )
                .await
                .map_err(|error| StepFailure::Failed(format!("{error:#}")));
        }
        let coordination = self
            .inner
            .interconnect
            .next_coordination_identity()
            .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
        let domain = checkpoint.placement.domain.clone();
        let payload_length = checkpoint.length;
        self.send_restored_state_action(
            node,
            &coordination,
            &domain,
            authority,
            InstallRestoredStateAction::Begin {
                placement: checkpoint.placement,
                branch_fingerprint: checkpoint
                    .branch_fingerprint
                    .map(|fingerprint| *fingerprint.fingerprint()),
                revision: checkpoint.revision,
                length: checkpoint.length,
                digest: checkpoint.digest,
            },
        )
        .await?;
        let mut offset = 0_u64;
        while offset < payload_length {
            nervix_primitives::task::consume_budget().await;
            let position = source_offset.checked_add(offset).ok_or_else(|| {
                StepFailure::Failed("restore state offset exceeds address space".to_string())
            })?;
            let length = payload_length
                .checked_sub(offset)
                .verified("the loop admits only offsets below the payload length")
                .min(
                    u64::try_from(RESTORE_STATE_CHUNK_BYTES)
                        .assured("the 64 KiB checkpoint chunk fits u64"),
                );
            let payload = read_sent_chunk(artifact.clone(), position, length).await?;
            let length = u64::try_from(payload.len())
                .verified("read_sent_chunk returned at most the requested 64 KiB");
            self.send_restored_state_action(
                node,
                &coordination,
                &domain,
                authority,
                InstallRestoredStateAction::Chunk { offset, payload },
            )
            .await?;
            offset = offset.checked_add(length).ok_or_else(|| {
                StepFailure::Failed("restore state offset exceeds address space".to_string())
            })?;
        }
        self.send_restored_state_action(
            node,
            &coordination,
            &domain,
            authority,
            InstallRestoredStateAction::Finish,
        )
        .await
    }

    async fn send_restored_state_action(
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

    /// Records `step` with `effect` in consensus, which applies the effect unless the step is
    /// already recorded.
    async fn record_restore_step(
        &self,
        execution: &CommandExecution,
        step: &RestoreStep,
        effect: RestoreStepEffect,
    ) -> Result<(), StepFailure> {
        match self
            .inner
            .consensus
            .apply_restore_step(execution.reference.clone(), step.clone(), effect)
            .await
        {
            Ok(()) => Ok(()),
            Err(error) => Err(self.consensus_step_failure(&error).await),
        }
    }

    /// The failure a consensus refusal of a restore step stands for.
    async fn consensus_step_failure(&self, error: &Report<ConsensusError>) -> StepFailure {
        if let ConsensusError::LeadershipLost { observed } = error.current_context() {
            let redirect = self.not_leader_response("", observed.clone()).await;
            return StepFailure::LeadershipLost(Box::new(redirect));
        }
        StepFailure::Failed(format!("{error:#}"))
    }

    /// Makes a domain the restore created usable in its stopped state on every live node.
    async fn make_restored_domain_usable(&self, domain: &DomainName) -> Result<(), StepFailure> {
        if let Err(error) = self.apply_current_cluster_state().await {
            return Err(StepFailure::Failed(format!(
                "domain '{domain}' was created, but its stopped state did not become usable: \
                 {error:#}"
            )));
        }
        if let Err(error) = self.wait_for_authoritative_visibility().await {
            return Err(StepFailure::Failed(format!(
                "domain '{domain}' was created, but authoritative visibility did not complete: \
                 {error:#}"
            )));
        }
        Ok(())
    }

    /// Imports every completed version of `domain` under its archived number, each installed from
    /// its section of the staged archive and completed on every live node.
    async fn import_restored_versions(
        &self,
        execution: &CommandExecution,
        domain: &PlannedDomain,
        archive: &VerifiedArchive,
    ) -> Result<(), StepFailure> {
        let owner = execution
            .owner()
            .verified("an applying execution retains its owner");
        for version in &domain.versions {
            nervix_primitives::task::consume_budget().await;
            let id = &version.resource.id;
            let import = ImportedResourceVersion {
                conversions: archive.conversions(),
                restore: &execution.reference,
                key: restored_upload_key(owner, id),
                resource: version.resource.clone(),
                archive_path: archive.path(),
                offset: version.archive.offset,
            };
            if let Err(error) = self.install_imported_resource_version(import).await {
                if let Some(ConsensusError::LeadershipLost { observed }) =
                    error.downcast_ref::<ConsensusError>()
                {
                    let redirect = self.not_leader_response("", observed.clone()).await;
                    return Err(StepFailure::LeadershipLost(Box::new(redirect)));
                }
                if let Some(room) = BranchStateRestoreError::missing_room(&error) {
                    return Err(StepFailure::MissingRoom { room });
                }
                return Err(StepFailure::Failed(format!(
                    "version {} of resource '{}' was not imported: {error:#}",
                    id.version, id.identifier
                )));
            }
        }
        Ok(())
    }

    /// Applies `domain`'s models as one batch, unless an earlier attempt of the restore already
    /// applied exactly them, as the committed Models show. The restore holds the domain's mutation
    /// lease from its admission, so no other command changed the domain's models since.
    async fn apply_restored_models(
        &self,
        execution: &CommandExecution,
        domain: &PlannedDomain,
        archive: &VerifiedArchive,
    ) -> Result<(), StepFailure> {
        let current = Box::pin(self.inner.consensus.domain_planning_inputs(&domain.target))
            .await
            .committed_models();
        if !current.is_empty() {
            let mut applied = current.len() == domain.models.len();
            for model in &domain.models {
                if current.get(&model.node_ref()) != Some(model) {
                    applied = false;
                }
            }
            if applied {
                return Ok(());
            }
            return Err(StepFailure::Failed(format!(
                "domain '{}' holds models the restore did not apply",
                domain.target
            )));
        }
        if domain.models.is_empty() {
            return Ok(());
        }
        let Some(lease) = execution.domain_mutation(&domain.target) else {
            return Err(StepFailure::Failed(format!(
                "the restore holds no mutation lease for domain '{}'",
                domain.target
            )));
        };
        let result = self
            .process_restored_model_batch(
                create_statements(domain),
                archive.models_text(&domain.source),
                &domain.target,
                lease,
                domain.partitions.as_ref(),
            )
            .await;
        if result.is_not_leader() {
            return Err(StepFailure::LeadershipLost(Box::new(result)));
        }
        if !result.succeeded() {
            return Err(StepFailure::Failed(result.message));
        }
        Ok(())
    }
}
