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

use std::collections::BTreeMap;

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_backup::DescribedRuntimeState;
use nervix_consensus::{CommandExecution, ConsensusError, RestoreStepEffect};
use nervix_execution::Executor;
use nervix_interconnect::{RuntimeState, StatePlacementEnvelope, backup::RestoreStateInventory};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeName, ClusterSchedule, DomainName, ModelKind, NodeRef,
    PlannedServerRoom, ResourceId, ResourceUploadIdentity, ResourceUploadKey, RestoreState,
    RestoreStateAuthority, RestoreStep, SchemaFingerprint, UserName,
};
use nervix_primitives::sync::Arc;

use super::{
    branch_state::{BranchStateRestoreError, KeyspaceConversion, WindowStateConversion},
    inferencer::InferencerConversion,
    installation::{CheckpointInstaller, PlacedCheckpoint},
    materialized::{
        ArchivedMaterializedUnit, MaterializedConversion, RegroupTarget,
        RegroupedMaterializedConversion,
    },
    partitions::{RegroupedLifecycle, RestoredPartitions},
    planned_memory::RestoredMemory,
    prepare::{
        RegroupedLifecycleConversion, RestoredParametrizations, VerifiedArchive, create_statements,
    },
    runner::{RestoreSteps, StepFailure},
};
use crate::{
    application::{
        backup::{interconnect::InstallRestoredStateAction, restore_storage::StagedBytes},
        model_mutation::RestoredModelBatch,
        resource::ImportedResourceVersion,
        session_service::SessionServiceImpl,
    },
    registry::{PlannedDomain, RestorePlan, deduplicator_skip_reason},
};

/// What restoring the regrouped state of one domain's divided entities reads.
struct RegroupedState<'a> {
    domain: &'a PlannedDomain,
    archive: &'a VerifiedArchive,
    installer: &'a CheckpointInstaller<'a>,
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

/// Lifecycle checkpoints are installed before the rest of a domain's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum InstallationPass {
    Lifecycle,
    State,
}

/// The next checkpoint in a pass. Its regrouped checkpoints precede its archive sections.
#[derive(Debug, Clone, Copy)]
enum InstallationPoint {
    Regrouped(usize),
    Archived(usize),
}

impl InstallationPass {
    /// Where this pass starts after a retry. A completed pass has no remaining work.
    fn start_at(self, resumed_at: Option<(Self, InstallationPoint)>) -> Option<InstallationPoint> {
        match resumed_at {
            Some((resumed_pass, _)) if self < resumed_pass => None,
            Some((resumed_pass, point)) if self == resumed_pass => Some(point),
            _ => Some(InstallationPoint::Regrouped(0)),
        }
    }
}

/// A state installation that stopped at a checkpoint whose conversion found no room.
struct InterruptedInstallation {
    installation: StateInstallation,
    pass: InstallationPass,
    next: InstallationPoint,
}

/// Counts the regrouped checkpoints a pass visits and the prefix its inventories already name.
struct RegroupedProgress {
    visited: usize,
    completed: usize,
}

impl RegroupedProgress {
    fn needs_checkpoint(&mut self) -> bool {
        let index = self.visited;
        self.visited = self
            .visited
            .checked_add(1)
            .assured("the regrouped checkpoints fit the address space");
        index >= self.completed
    }

    fn installed(&mut self) {
        self.completed = self.visited;
    }
}

/// What a run of a restore's steps takes over from one that ended for want of room, and what it
/// leaves to the next when it ends so itself. The new run starts with the step that found no room.
#[derive(Default)]
pub(super) struct StepResumption {
    /// Draws restore metadata from the room the restore waited for.
    pub(super) room: Option<Executor>,
    installation: Option<InterruptedInstallation>,
}

impl StepResumption {
    /// Keeps the staged inventory and the next checkpoint when this attempt needs more Data.
    fn installation_failure(
        &mut self,
        failure: StepFailure,
        installation: StateInstallation,
        pass: InstallationPass,
        next: InstallationPoint,
    ) -> StepFailure {
        if let StepFailure::MissingRoom { .. } = &failure {
            self.installation = Some(InterruptedInstallation {
                installation,
                pass,
                next,
            });
        }
        failure
    }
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
    /// What the domains whose models are applied are planned to leave of the servers' room.
    pub(super) memory: &'a mut RestoredMemory,
}

impl RestoreSteps for ServerRestoreSteps<'_> {
    async fn apply(&mut self, step: &RestoreStep) -> Result<(), StepFailure> {
        #[cfg(feature = "testing")]
        self.service
            .inner
            .runtime
            .pause_restore_step_if_armed(self.service.inner.consensus.local_node_id(), step)
            .await;
        self.apply_and_record(step).await
    }
}

impl ServerRestoreSteps<'_> {
    /// Applies `step` of the restore the execution records, and records it. A step that installs
    /// state goes on with what the resumption holds, and leaves its installation there when a
    /// keyspace it converts finds no room.
    async fn apply_and_record(&mut self, step: &RestoreStep) -> Result<(), StepFailure> {
        let Self {
            service,
            execution,
            plan,
            archive,
            state,
            resumption,
            memory,
        } = self;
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
                service.record_restore_step(execution, step, effect).await
            }
            RestoreStep::CreateDomain(target) => {
                let domain = planned_domain(plan, target)?;
                let effect = RestoreStepEffect::Domain {
                    state: Box::new(domain.state.clone()),
                    resources: domain.resources.clone(),
                };
                service.record_restore_step(execution, step, effect).await?;
                service.make_restored_domain_usable(target).await
            }
            RestoreStep::ImportResources(target) => {
                let domain = planned_domain(plan, target)?;
                service
                    .import_restored_versions(execution, domain, archive)
                    .await?;
                service
                    .record_restore_step(execution, step, RestoreStepEffect::Completion)
                    .await
            }
            RestoreStep::ApplyModels(target) => {
                let domain = planned_domain(plan, target)?;
                service
                    .count_restored_memory(plan, Some(target), memory)
                    .await;
                service
                    .apply_restored_models(execution, domain, archive, memory.rooms())
                    .await?;
                let authority = service
                    .install_restored_state(execution, domain, archive, *state, resumption)
                    .await?;
                service
                    .record_restore_step(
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
    /// Each checkpoint is converted in the room its restore claimed beside the archive, and goes
    /// straight into the state store of every node that keeps it.
    ///
    /// A conversion that needs more room leaves its pass and checkpoint in `resumption`. The
    /// restore gives back the Data it holds and continues from that checkpoint when it has enough
    /// room. It keeps the checkpoints it has already staged and the inventories that count them.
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
            Some(interrupted) => (
                interrupted.installation,
                Some((interrupted.pass, interrupted.next)),
            ),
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
        let executor = archive.conversions();
        let installer = CheckpointInstaller {
            service: self,
            authority: &authority,
            room: archive.installation_room(executor),
        };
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
        for pass in [InstallationPass::Lifecycle, InstallationPass::State] {
            nervix_primitives::task::consume_budget().await;
            if state == RestoreState::ConfigurationOnly {
                break;
            }
            let Some(point) = pass.start_at(resumed_at) else {
                continue;
            };
            if let InstallationPoint::Regrouped(completed) = point
                && let (Some(partitions), Some(scheduled)) = (partitions.as_ref(), scheduled)
            {
                let regrouped = RegroupedState {
                    domain,
                    archive,
                    installer: &installer,
                    scheduled,
                    partitions,
                };
                let mut progress = RegroupedProgress {
                    visited: 0,
                    completed,
                };
                let installed = match pass {
                    InstallationPass::Lifecycle => {
                        Self::install_regrouped_lifecycles(
                            &regrouped,
                            &mut inventories,
                            &mut progress,
                        )
                        .await
                    }
                    InstallationPass::State => {
                        Self::install_regrouped_materialized(
                            &regrouped,
                            &mut inventories,
                            &mut progress,
                        )
                        .await
                    }
                };
                if let Err(failure) = installed {
                    return Err(resumption.installation_failure(
                        failure,
                        StateInstallation {
                            authority,
                            schedule,
                            inventories,
                        },
                        pass,
                        InstallationPoint::Regrouped(progress.completed),
                    ));
                }
            }
            let first = match point {
                InstallationPoint::Regrouped(_) => 0,
                InstallationPoint::Archived(index) => index,
            };
            for (index, archived) in archive
                .states_for(&domain.source)
                .iter()
                .enumerate()
                .skip(first)
            {
                nervix_primitives::task::consume_budget().await;
                let is_lifecycle =
                    matches!(archived, DescribedRuntimeState::BranchLifecycle { .. });
                if is_lifecycle != (pass == InstallationPass::Lifecycle) {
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
                        // A restored branch starts no generation of its own: its lifecycle is
                        // restored without one, so its save takes every branch's generation.
                        RuntimeState::WasmProcessor {
                            schema,
                            generation: generations.default_generation(),
                        }
                    }
                    state => state,
                };
                let checkpoint = PlacedCheckpoint {
                    placement: StatePlacementEnvelope {
                        domain: domain.target.clone(),
                        state: runtime_state,
                        kind: reference.kind,
                        identifier: reference.identifier.clone(),
                        unit,
                        branch_key,
                    },
                    branch_fingerprint,
                    revision,
                    assigned: &placed_unit.assigned_nodes,
                };
                let installed = match archived {
                    DescribedRuntimeState::Inferencer {
                        descriptor, values, ..
                    } => {
                        let conversion = InferencerConversion::of(
                            executor,
                            archive,
                            descriptor,
                            values,
                            scheduled,
                            &lifecycles,
                        )
                        .map_err(|error| checkpoint.conversion_failure(&error))?;
                        installer
                            .install_converted(checkpoint, &conversion, &mut inventories)
                            .await
                    }
                    DescribedRuntimeState::Wasm { guest, .. } => {
                        let save = StagedBytes {
                            file: archive.artifact(),
                            position: guest.offset,
                            length: guest.length,
                        };
                        let digest = *guest.digest.as_bytes();
                        installer
                            .install_native(checkpoint, save, digest, &mut inventories)
                            .await
                    }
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
                        let conversion = MaterializedConversion {
                            executor,
                            archive,
                            descriptor,
                            groups,
                            schema: schema.clone(),
                            declarations: Arc::new(declarations),
                        };
                        installer
                            .install_converted(checkpoint, &conversion, &mut inventories)
                            .await
                    }
                    DescribedRuntimeState::BranchLifecycle { .. }
                    | DescribedRuntimeState::KafkaOffsets { .. } => {
                        let conversion = archive
                            .record_conversion(executor, &domain.source, index)
                            .map_err(|error| checkpoint.conversion_failure(&error))?;
                        installer
                            .install_converted(checkpoint, &conversion, &mut inventories)
                            .await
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
                        let conversion = KeyspaceConversion {
                            archive,
                            room: &room,
                            descriptor,
                            groups,
                            key_schema,
                        };
                        installer
                            .install_converted(checkpoint, &conversion, &mut inventories)
                            .await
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
                        let conversion = WindowStateConversion::of(
                            executor,
                            archive,
                            descriptor,
                            groups,
                            window_schemas,
                        )
                        .map_err(|error| checkpoint.conversion_failure(&error))?;
                        installer
                            .install_converted(checkpoint, &conversion, &mut inventories)
                            .await
                    }
                };
                if let Err(failure) = installed {
                    return Err(resumption.installation_failure(
                        failure,
                        StateInstallation {
                            authority,
                            schedule,
                            inventories,
                        },
                        pass,
                        InstallationPoint::Archived(index),
                    ));
                }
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

    /// Installs, for every entity a parametrizer's partitions divide, one branch lifecycle per unit
    /// of the restored count: every archived entry whose key that unit owns, from whichever unit
    /// archived it.
    async fn install_regrouped_lifecycles(
        regrouped: &RegroupedState<'_>,
        inventories: &mut std::collections::BTreeMap<ClusterNodeName, RestoreStateInventory>,
        progress: &mut RegroupedProgress,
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
            let units = RegroupedLifecycle::regroup(node, archived.records)
                .await
                .map_err(|error| StepFailure::Failed(format!("{error:#}")))?;
            for lifecycle in units {
                nervix_primitives::task::consume_budget().await;
                let Some(placed_unit) = node.placement.unit(lifecycle.unit) else {
                    continue;
                };
                if !progress.needs_checkpoint() {
                    continue;
                }
                let checkpoint = PlacedCheckpoint {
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
                    assigned: &placed_unit.assigned_nodes,
                };
                let conversion = RegroupedLifecycleConversion {
                    executor: regrouped.archive.conversions(),
                    entity: &reference.identifier,
                    lifecycle: Arc::new(lifecycle),
                    archived_bytes: archived.length,
                };
                regrouped
                    .installer
                    .install_converted(checkpoint, &conversion, inventories)
                    .await?;
                progress.installed();
            }
        }
        Ok(())
    }

    /// Installs, for every materialized relay a parametrizer's partitions divide, one checkpoint
    /// per unit of the restored count: every archived row whose key that unit owns, from whichever
    /// unit archived it.
    async fn install_regrouped_materialized(
        regrouped: &RegroupedState<'_>,
        inventories: &mut std::collections::BTreeMap<ClusterNodeName, RestoreStateInventory>,
        progress: &mut RegroupedProgress,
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
                if !progress.needs_checkpoint() {
                    continue;
                }
                // The unit's own archived rows come first, so a key archived twice keeps them.
                archived.sort_by_key(|source| source.descriptor.unit != *unit);
                let checkpoint = PlacedCheckpoint {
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
                    assigned: &placed_unit.assigned_nodes,
                };
                let conversion = RegroupedMaterializedConversion {
                    executor: regrouped.archive.conversions(),
                    archive: regrouped.archive,
                    archived: &archived,
                    target: RegroupTarget { unit: *unit, node },
                    schema: schema.clone(),
                    declarations: declarations.clone(),
                };
                regrouped
                    .installer
                    .install_converted(checkpoint, &conversion, inventories)
                    .await?;
                progress.installed();
            }
        }
        Ok(())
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
        match error.current_context() {
            ConsensusError::LeadershipLost { observed } => {
                let redirect = self.not_leader_response("", observed.clone()).await;
                StepFailure::LeadershipLost(Box::new(redirect))
            }
            ConsensusError::Conflict(
                nervix_consensus::ConsensusConflict::UserAccessSelfTarget { name },
            ) => StepFailure::Rejected {
                disposition: Box::new(
                    crate::application::command_result::CommandDisposition::UserAccessSelfTarget(
                        name.clone(),
                    ),
                ),
                reason: format!("{error:#}"),
            },
            ConsensusError::Conflict(nervix_consensus::ConsensusConflict::LastEnabledUser) => {
                StepFailure::Rejected {
                    disposition: Box::new(
                        crate::application::command_result::CommandDisposition::LastEnabledUser,
                    ),
                    reason: format!("{error:#}"),
                }
            }
            _ => StepFailure::Failed(format!("{error:#}")),
        }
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

    /// Applies `domain`'s models as one batch, on servers with these `rooms`, unless an earlier
    /// attempt of the restore already applied exactly them, as the committed Models show. The
    /// restore holds the domain's mutation lease from its admission, so no other command changed
    /// the domain's models since.
    async fn apply_restored_models(
        &self,
        execution: &CommandExecution,
        domain: &PlannedDomain,
        archive: &VerifiedArchive,
        rooms: &BTreeMap<ClusterNodeName, PlannedServerRoom>,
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
                RestoredModelBatch {
                    lease,
                    partitions: domain.partitions.as_ref(),
                    rooms,
                },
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

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    #[test]
    fn a_restore_retries_its_lifecycle_checkpoint_and_runs_the_whole_next_pass() {
        let stopped_at = Some((InstallationPass::Lifecycle, InstallationPoint::Archived(3)));
        assert!(matches!(
            InstallationPass::Lifecycle.start_at(stopped_at),
            Some(InstallationPoint::Archived(3))
        ));
        assert!(matches!(
            InstallationPass::State.start_at(stopped_at),
            Some(InstallationPoint::Regrouped(0))
        ));
    }

    #[test]
    fn retries_do_not_count_regrouped_checkpoints_twice() {
        let stopped_at = Some((InstallationPass::State, InstallationPoint::Regrouped(2)));
        assert!(InstallationPass::Lifecycle.start_at(stopped_at).is_none());
        let Some(InstallationPoint::Regrouped(completed)) =
            InstallationPass::State.start_at(stopped_at)
        else {
            panic!("the state pass retries the first regrouped checkpoint it had yet to install");
        };
        let mut progress = RegroupedProgress {
            visited: 0,
            completed,
        };
        assert!(!progress.needs_checkpoint());
        assert!(!progress.needs_checkpoint());
        assert!(progress.needs_checkpoint());
        progress.installed();
        assert_eq!(progress.completed, 3);
    }
}
