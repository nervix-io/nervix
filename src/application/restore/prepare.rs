//! Verifying a restore's staged archive, and planning the restore before anything changes.
//!
//! Layer: edges.
//!
//! - **Owns.** Reading and verifying every section of a staged archive off the async workers,
//!   parsing each domain's models, planning the restore against the users and domains the cluster
//!   has, planning each domain's model run with the transaction planner, converting the archived
//!   state once to find what an installation would refuse, and the restore metadata all of it
//!   holds: the archive's description, and the room its keyspaces convert in when the restore has
//!   to wait for that.
//! - **Depends on.** The archive as its restore staged it, the archive format's reader, the language
//!   layer, and the decision layer's restore and transaction planners.
//! - **Must not know.** How a plan is applied, how the archive found room in the staging area, or
//!   which transport carried it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        edge,
        reason = "archive intake edge parses external Plexus before decision-layer planning"
    )
)]

mod branch_keys;
mod metadata;
mod native;

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, BufReader, Read},
    path::Path,
};

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_backup::{
    ArchiveContents, ArchiveReadError, DescribedRuntimeState, DescribedSection, SectionPath,
    read_archive_contents,
};
use nervix_execution::{
    Cancellation, ChargedBytes, CpuForm, CpuSemaphore, Executor, MemoryClass, Reservation,
};
use nervix_models::{
    CreateStatement, DomainName, Model, ModelKind, ModelName, PlacedNode, RequestedResourceVersion,
    ResourceUpload, ResourceUploadState, ResourceUploads, ResourceUploadsError, Restore,
    RestoreMode, RestoreState, RestoreStep, ScheduledDomain, Statement, Timestamp,
    TransactionImpactReport, UserName,
};
use nervix_plexus::client_statement::{ClientStatement, parse_client_statement_sources};
use nervix_primitives::sync::Arc;
use thiserror::Error;

use self::branch_keys::ArchivedKeyPlace;
pub(in crate::application) use self::branch_keys::RestoredParametrizations;
pub(super) use self::{metadata::DescriptionCharge, native::RegroupedLifecycleConversion};
use super::{
    branch_state::{
        BranchStateRestoreError, ConversionRoom, KeyspaceConversion, WindowStateConversion,
    },
    conversions::{InstallationRoom, check},
    inferencer::InferencerConversion,
    materialized::{
        ArchivedMaterializedUnit, MaterializedConversion, RegroupTarget,
        RegroupedMaterializedConversion,
    },
    partitions::RestoredPartitions,
    staging_room::StagedRestoreArchive,
    steps::restored_upload_key,
};
use crate::{
    application::{
        backup::retained::RetainedArtifact as _, session_service::SessionServiceImpl,
        transaction::restored::RestoredDomainInputs,
    },
    registry::{
        ArchiveToRestore, ExistingState, PlannedDomain, RestorePlan, deduplicator_skip_reason,
    },
    runtime::{
        SnapshotStaging, SnapshotStagingError, StagedArtifact, StagingNeed, restored_keyspace_bytes,
    },
};

/// Why a restore was refused before it changed anything. No variant carries archive contents.
#[derive(Debug, Error)]
pub(in crate::application) enum RestoreRefusal {
    #[error("the archive has no captured label policy for domain {domain}")]
    MissingLabelPolicy { domain: DomainName },
    #[error("labels in domain {domain} exceed the archive's captured committed policy")]
    InvalidLabels { domain: DomainName },
    #[error("the archive could not be read on this node")]
    Unreadable,
    #[error("the archive metadata exceeds the node's available restore preparation budget")]
    MetadataAdmission,
    #[error("the archive is not a valid backup archive")]
    InvalidArchive,
    #[error("the models of domain '{domain}' do not parse at line {line}")]
    ModelsDoNotParse { domain: DomainName, line: usize },
    #[error(
        "statement {statement} of the models of domain '{domain}', at line {line}, does not \
         create a model"
    )]
    NotAModel {
        domain: DomainName,
        statement: usize,
        line: usize,
    },
    #[error("the restore cannot be applied to this cluster")]
    Plan,
    #[error(
        "the archive's {archive} bytes fill the leader's staging area of {area} bytes, which \
         leaves no room to convert the state it holds"
    )]
    NoRoomBesideArchive { archive: u64, area: u64 },
    #[error("RESUME cannot run the restored domains: licensing stopped processing: {reason}")]
    LicensingStop {
        reason: nervix_models::LicensingStopReason,
    },
    #[error("the models of domain '{domain}' do not form a valid configuration")]
    ModelRun { domain: DomainName },
    #[error("materialized state of relay '{entity}' in domain '{domain}' could not be prepared")]
    MaterializedState {
        domain: DomainName,
        entity: nervix_models::ModelName,
    },
    #[error("archived branch state of '{entity}' in domain '{domain}' could not be prepared")]
    BranchState {
        domain: DomainName,
        entity: nervix_models::ModelName,
    },
    #[error(
        "{place} in archive section '{section}' does not belong to the parametrization of {} '{entity}' \
         in domain '{domain}'",
        .kind.as_str()
    )]
    BranchKey {
        domain: DomainName,
        kind: ModelKind,
        entity: ModelName,
        section: SectionPath,
        place: ArchivedKeyPlace,
    },
    #[error(
        "the restored {} '{entity}' of domain '{domain}' declares no parametrization its archived branch \
         keys could belong to",
        .kind.as_str()
    )]
    UndeclaredParametrization {
        domain: DomainName,
        kind: ModelKind,
        entity: ModelName,
    },
}

/// Why one section of a verified archive could not be read whole.
#[derive(Debug, Error)]
pub(in crate::application) enum ArchiveSectionReadError {
    #[error("the archive section is longer than its {limit}-byte bound")]
    TooLong { limit: u64 },
    #[error("reading the archive section could not be admitted")]
    Admission,
    #[error("the archive section could not be read")]
    Read,
}

/// An archive a restore stream staged and verified, with each domain's models parsed.
pub(in crate::application) struct VerifiedArchive {
    staged: Arc<StagedRestoreArchive>,
    data: Arc<VerifiedArchiveData>,
}

struct VerifiedArchiveData {
    contents: ArchiveContents,
    models: BTreeMap<DomainName, Vec<Model<RequestedResourceVersion>>>,
    /// What the archive's description, and everything planned from it, holds of restore metadata.
    description: DescriptionCharge,
}

/// A restore's archive, open again after the restore gave it back to wait for memory.
pub(super) struct ReopenedArchive {
    pub(super) archive: VerifiedArchive,
    /// Draws restore metadata from the room the restore waited for together with the archive's
    /// description.
    pub(super) conversions: Executor,
}

/// A restore planned from its archive, before anything changes.
pub(super) struct PlannedRestore {
    pub(super) archive: VerifiedArchive,
    pub(super) plan: RestorePlan,
    /// Each domain's model run, in plan order.
    pub(super) model_runs: Vec<Option<TransactionImpactReport>>,
}

impl VerifiedArchive {
    /// The room the deduplicator keyspaces of `domains` convert in: their restore metadata is drawn
    /// through `conversions`, and the largest of them can take as much as the archive says of it,
    /// up to everything the class holds beside the archive's description.
    pub(super) fn conversion_room<'plan>(
        &self,
        conversions: Executor,
        domains: impl IntoIterator<Item = &'plan PlannedDomain>,
    ) -> ConversionRoom {
        let class = conversions.memory(MemoryClass::RestoreMetadata);
        let beside = class
            .capacity_bytes
            .checked_sub(self.data.description.bytes())
            .verified("the class granted the description's charge");
        let mut room = 0_u64;
        for domain in domains {
            for state in self.states_for(&domain.source) {
                let DescribedRuntimeState::Deduplicator {
                    descriptor, groups, ..
                } = state
                else {
                    continue;
                };
                let Some(schema) = domain.branch_state_schemas.deduplicator(&descriptor.entity)
                else {
                    continue;
                };
                let keyspace = restored_keyspace_bytes(
                    descriptor.keys,
                    schema,
                    groups.iter().map(|group| group.length),
                );
                let keyspace = match keyspace {
                    Some(bytes) => bytes.min(beside),
                    None => beside,
                };
                room = room.max(keyspace);
            }
        }
        ConversionRoom::new(conversions, room)
    }

    /// The room an installation converts this archive's checkpoints in, one after another. `executor`
    /// admits what a conversion writes that keeps no file.
    pub(super) fn installation_room<'r>(&'r self, executor: &'r Executor) -> InstallationRoom<'r> {
        InstallationRoom::new(executor, self.staged.claim(), &self.data.description)
    }

    /// Refuses the archive when it holds state of `domains` that is converted when it is installed
    /// and leaves none of `staging` for that. A guest's save is installed from the archive as it is.
    fn require_room_beside<'plan>(
        &self,
        staging: &SnapshotStaging,
        domains: impl IntoIterator<Item = &'plan PlannedDomain>,
    ) -> Result<(), Report<RestoreRefusal>> {
        let archive = self.staged.length();
        let area = staging.area_bytes();
        let with_a_checkpoint = StagingNeed::of_file(archive).and(StagingNeed::of_file(1));
        if with_a_checkpoint <= StagingNeed::of_file(area) {
            return Ok(());
        }
        for domain in domains {
            for state in self.states_for(&domain.source) {
                if !matches!(state, DescribedRuntimeState::Wasm { .. }) {
                    return Err(Report::new(RestoreRefusal::NoRoomBesideArchive {
                        archive,
                        area,
                    }));
                }
            }
        }
        Ok(())
    }

    pub(in crate::application) fn states_for(
        &self,
        domain: &DomainName,
    ) -> &[DescribedRuntimeState] {
        match self
            .data
            .contents
            .description
            .domains
            .iter()
            .find(|described| &described.capture.domain == domain)
        {
            Some(described) => described.state.as_slice(),
            None => &[],
        }
    }

    pub(in crate::application) fn skipped_state_for(
        &self,
        domain: &DomainName,
    ) -> &[nervix_backup::SkippedStateSection] {
        match self
            .data
            .contents
            .description
            .domains
            .iter()
            .find(|described| &described.capture.domain == domain)
        {
            Some(described) => described.skipped_state.as_slice(),
            None => &[],
        }
    }

    /// Read one archived section of at most `limit` bytes whole, charging it to the bulk budget
    /// through `executor`, which draws from its conversion's share. A longer section is refused
    /// before a byte of it is read.
    pub(in crate::application) async fn read_bounded_section(
        &self,
        executor: &Executor,
        section: &DescribedSection,
        limit: u64,
    ) -> Result<ChargedBytes, Report<ArchiveSectionReadError>> {
        if section.length > limit {
            return Err(Report::new(ArchiveSectionReadError::TooLong { limit }));
        }
        let read =
            StagedArtifact::read_section(self.artifact(), executor, section.offset, section.length)
                .await;
        match read {
            Ok(bytes) => Ok(bytes),
            Err(error) => {
                let context = match error.current_context() {
                    SnapshotStagingError::Admission => ArchiveSectionReadError::Admission,
                    _ => ArchiveSectionReadError::Read,
                };
                Err(error.change_context(context))
            }
        }
    }

    /// When the backup that wrote the archive read its contents.
    pub(in crate::application) fn captured_at(&self) -> Timestamp {
        self.data.contents.description.manifest.captured_at
    }

    /// The staged archive file, which holds every section at the offset its description names.
    pub(in crate::application) fn path(&self) -> &Path {
        self.staged.file().path()
    }

    /// Keeps the verified archive and its disk quota alive through an admitted state read.
    pub(in crate::application) fn artifact(&self) -> Arc<StagedArtifact> {
        self.staged.file().clone()
    }

    /// The archive as its restore staged it, together with the restore's staging room.
    pub(super) fn staged(&self) -> Arc<StagedRestoreArchive> {
        self.staged.clone()
    }

    /// The Plexus of the archived domain `domain`, as the archive holds it.
    pub(in crate::application) fn models_text(&self, domain: &DomainName) -> &str {
        match self.data.contents.models.get(domain) {
            Some(text) => text.as_str(),
            None => "",
        }
    }
}

/// A reader that stops once the storage job reading it is cancelled.
struct CancellableRead<'job, R> {
    inner: R,
    cancellation: &'job Cancellation,
}

impl<R: Read> Read for CancellableRead<'_, R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.cancellation.is_cancelled() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "the archive read was cancelled",
            ));
        }
        self.inner.read(buffer)
    }
}

impl SessionServiceImpl {
    /// Reads every section of `staged` and verifies it against its manifest, off the async
    /// workers, and parses each domain's models. An archive that does not verify is released.
    pub(super) async fn verify_restore_archive(
        &self,
        staged: Arc<StagedRestoreArchive>,
    ) -> Result<VerifiedArchive, Report<RestoreRefusal>> {
        let executor = self.inner.runtime.executor();
        let description = metadata::reserve_metadata(executor, staged.file().clone()).await?;
        self.open_restore_archive(staged, description).await
    }

    /// Opens `archive` again together with `room` more restore metadata for its conversions.
    ///
    /// Everything the restore holds of the class goes back first, its archive's description and
    /// what was planned from it included, and the description and the room are then one charge the
    /// restore waits for while it holds nothing. So a full class holds the restore back, and never
    /// behind what the restore itself holds.
    pub(super) async fn reopen_with_conversion_room(
        &self,
        archive: VerifiedArchive,
        room: u64,
    ) -> Result<ReopenedArchive, Report<RestoreRefusal>> {
        let VerifiedArchive { staged, data } = archive;
        let description = data.description.bytes();
        drop(data);
        let admitted = description
            .checked_add(room)
            .ok_or_else(|| Report::new(RestoreRefusal::MetadataAdmission))?;
        let executor = self.inner.runtime.executor();
        let held = executor
            .reserve(MemoryClass::RestoreMetadata, admitted)
            .await
            .change_context(RestoreRefusal::MetadataAdmission)?;
        let (description, room) = held
            .split(description)
            .verified("the charge holds the description beside the room");
        let conversions = executor
            .allowance_of(room)
            .verified("the room was split from a charge of the restore metadata class");
        let archive = self.open_restore_archive(staged, description).await?;
        Ok(ReopenedArchive {
            archive,
            conversions,
        })
    }

    /// Reads and verifies `staged`, whose contents and parsed models `description` admits for as
    /// long as they live.
    async fn open_restore_archive(
        &self,
        staged: Arc<StagedRestoreArchive>,
        description: Reservation,
    ) -> Result<VerifiedArchive, Report<RestoreRefusal>> {
        let executor = self.inner.runtime.executor();
        let archive = staged.file().clone();
        let read = executor
            .run_blocking(description, move |charge, cancellation| {
                let file = archive.open_at(0).change_context(ArchiveReadError::Read)?;
                let contents = read_archive_contents(CancellableRead {
                    inner: BufReader::new(file),
                    cancellation,
                })?;
                Ok::<_, Report<ArchiveReadError>>((contents, charge))
            })
            .await
            .change_context(RestoreRefusal::Unreadable)?;
        let (contents, description) = read.change_context(RestoreRefusal::InvalidArchive)?;
        let share = executor.clone();
        let data = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                description,
                move |charge, cancellation| {
                    let mut models = BTreeMap::new();
                    let policies = contents
                        .description
                        .manifest
                        .domains
                        .iter()
                        .map(|capture| (&capture.domain, &capture.entity_label_policy))
                        .collect::<BTreeMap<_, _>>();
                    for (domain, text) in &contents.models {
                        cancellation
                            .check()
                            .change_context(RestoreRefusal::Unreadable)?;
                        let parsed = parse_models(domain, text)?;
                        let policy = policies.get(domain).ok_or_else(|| {
                            Report::new(RestoreRefusal::MissingLabelPolicy {
                                domain: domain.clone(),
                            })
                        })?;
                        for model in &parsed {
                            model.labels().validate(&policy.limits).change_context(
                                RestoreRefusal::InvalidLabels {
                                    domain: domain.clone(),
                                },
                            )?;
                        }
                        models.insert(domain.clone(), parsed);
                    }
                    Ok::<_, Report<RestoreRefusal>>(VerifiedArchiveData {
                        contents,
                        models,
                        description: DescriptionCharge::new(&share, charge),
                    })
                },
            )
            .await
            .change_context(RestoreRefusal::Unreadable)??;
        Ok(VerifiedArchive {
            staged,
            data: Arc::new(data),
        })
    }

    /// Plans `restore` of `archive` against the users and domains the cluster has now, and against the
    /// room this node's staging area has beside the archive. A step in `recorded` was applied by an
    /// earlier attempt of the same restore and is not checked again.
    pub(super) async fn plan_restore(
        &self,
        restore: &Restore,
        archive: &VerifiedArchive,
        recorded: &BTreeSet<RestoreStep>,
    ) -> Result<RestorePlan, Report<RestoreRefusal>> {
        let users = self
            .inner
            .consensus
            .current_users()
            .await
            .into_keys()
            .collect();
        let domains = self
            .inner
            .consensus
            .current_domains()
            .await
            .into_keys()
            .collect();
        let data = archive.data.clone();
        let state = restore.state;
        let restore = restore.clone();
        let recorded = recorded.clone();
        let label_limits = nervix_models::EntityLabelLimits::from(&self.cluster_parameters());
        let executor = self.inner.runtime.executor();
        let charge = executor.charge_nothing(MemoryClass::Bulk);
        let plan = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                charge,
                move |_charge, cancellation| {
                    cancellation.check().change_context(RestoreRefusal::Plan)?;
                    RestorePlan::new(
                        &restore,
                        ArchiveToRestore {
                            description: &data.contents.description,
                            models: &data.models,
                        },
                        &ExistingState {
                            users: &users,
                            domains: &domains,
                            recorded: &recorded,
                            label_limits,
                        },
                    )
                    .change_context(RestoreRefusal::Plan)
                },
            )
            .await
            .change_context(RestoreRefusal::Plan)??;
        if state != RestoreState::ConfigurationOnly {
            let staging = self.inner.runtime.snapshot_staging();
            archive.require_room_beside(staging, plan.domains.values())?;
        }
        Ok(plan)
    }

    /// Plans `restore` of `archive`, not admitted yet, with each domain's model run and the state
    /// conversions its installation runs, so every refusal happens before the restore changes
    /// anything.
    ///
    /// A conversion that finds no room for its keys ends the attempt: the restore gives back
    /// everything it holds of restore metadata, waits for all of it together with the room its
    /// conversions take, and is planned again from its archive within that room.
    pub(super) async fn plan_whole_restore(
        &self,
        owner: &UserName,
        restore: &Restore,
        archive: VerifiedArchive,
    ) -> Result<PlannedRestore, Report<RestoreRefusal>> {
        let mut archive = archive;
        let mut conversions = self.inner.runtime.executor().clone();
        loop {
            nervix_primitives::task::consume_budget().await;
            let plan = self
                .plan_restore(restore, &archive, &BTreeSet::new())
                .await?;
            let planned = self
                .plan_model_runs(&plan, owner, &archive, restore, conversions)
                .await;
            let refusal = match planned {
                Ok(model_runs) => {
                    return Ok(PlannedRestore {
                        archive,
                        plan,
                        model_runs,
                    });
                }
                Err(refusal) => refusal,
            };
            let Some(room) = BranchStateRestoreError::missing_room(&refusal) else {
                return Err(refusal);
            };
            drop(plan);
            let reopened = self.reopen_with_conversion_room(archive, room).await?;
            archive = reopened.archive;
            conversions = reopened.conversions;
        }
    }

    /// Plans every domain's model run with the transaction planner, against the domain as the
    /// restore creates it, and returns each run's report, in plan order. A domain without models
    /// has no run to report. The keyspaces its state installation converts are converted here too,
    /// taking their restore metadata through `conversions`.
    async fn plan_model_runs(
        &self,
        plan: &RestorePlan,
        owner: &UserName,
        archive: &VerifiedArchive,
        restore: &Restore,
        conversions: Executor,
    ) -> Result<Vec<Option<TransactionImpactReport>>, Report<RestoreRefusal>> {
        // Only a dry run shows these reports. A restore that applies looks for its refusals here,
        // and plans the memory of each domain as it creates it.
        let mut rooms = match restore.mode {
            RestoreMode::DryRun => {
                let live = self.member_runs().await.voter_identities();
                Some(self.server_rooms(&live).await)
            }
            RestoreMode::Apply => None,
        };
        let room = archive.conversion_room(conversions, plan.domains.values());
        let mut reports = Vec::with_capacity(plan.domains.len());
        for domain in plan.domains.values() {
            nervix_primitives::task::consume_budget().await;
            if domain.models.is_empty() {
                reports.push(None);
                continue;
            }
            let refusal = || RestoreRefusal::ModelRun {
                domain: domain.target.clone(),
            };
            let statements = create_statements(domain);
            let resources = domain
                .resources
                .iter()
                .map(|declared| (declared.resource.clone(), declared.labels.clone()))
                .collect::<BTreeMap<_, _>>();
            let completed = completed_uploads(owner, domain).change_context_lazy(refusal)?;
            let planned = self
                .plan_restored_model_run(
                    RestoredDomainInputs {
                        state: &domain.state,
                        resources: &resources,
                        completed,
                        partitions: domain.partitions.as_ref(),
                    },
                    &statements,
                    rooms.as_ref(),
                )
                .await
                .change_context_lazy(refusal)?;
            let report = planned.report().change_context_lazy(refusal)?;
            if let Some(assessment) = report.memory() {
                rooms = Some(assessment.rooms_left());
            }
            if restore.state != RestoreState::ConfigurationOnly {
                let scheduled = planned
                    .steps()
                    .iter()
                    .rev()
                    .find_map(|step| match &step.kind {
                        crate::registry::PlannedTransactionStepKind::Models { plan } => {
                            plan.schedule.as_ref()
                        }
                        _ => None,
                    });
                if let Some(scheduled) = scheduled {
                    archive
                        .validate_branch_keys(&domain.source, scheduled)
                        .await?;
                }
                self.validate_branch_states(domain, archive, &room, scheduled)
                    .await?;
                if let Some(scheduled) = scheduled {
                    self.validate_regrouped_materialized(domain, archive, scheduled)
                        .await?;
                }
                for captured in archive.states_for(&domain.source) {
                    let nervix_backup::DescribedRuntimeState::Materialized {
                        descriptor,
                        groups,
                        ..
                    } = captured
                    else {
                        continue;
                    };
                    let Some(scheduled) = scheduled else {
                        continue;
                    };
                    let reference = nervix_models::NodeRef::new(
                        nervix_models::ModelKind::Relay,
                        descriptor.entity.clone(),
                    );
                    let Some(PlacedNode { node, placement }) = scheduled.node(&reference) else {
                        continue;
                    };
                    // A relay a parametrizer's partitions divide restores its rows regrouped by
                    // unit, which validation of the regrouped conversion covers.
                    if node.schema_fingerprint != descriptor.schema
                        || placement.unit(descriptor.unit).is_none()
                        || node.partition_parametrizer().is_some()
                    {
                        continue;
                    }
                    let Some(schema) = domain.materialized_schemas.get(&descriptor.entity) else {
                        continue;
                    };
                    let refusal = || RestoreRefusal::MaterializedState {
                        domain: domain.source.clone(),
                        entity: descriptor.entity.clone(),
                    };
                    let declarations =
                        RestoredParametrizations::of(&scheduled.schedule, &reference)
                            .change_context_lazy(refusal)?;
                    // Validate the conversion the installation runs before admission. It is only
                    // counted here, and no checkpoint namespace is published.
                    let conversion = MaterializedConversion {
                        executor: self.inner.runtime.executor(),
                        archive,
                        descriptor,
                        groups,
                        schema: schema.clone(),
                        declarations: Arc::new(declarations),
                    };
                    check(self.inner.runtime.snapshot_staging(), &conversion)
                        .await
                        .change_context_lazy(refusal)?;
                }
            }
            reports.push(Some(report));
        }
        Ok(reports)
    }
}

impl SessionServiceImpl {
    /// Validates the conversion installation runs for every unit of each materialized relay a
    /// parametrizer's partitions divide: the rows of every archived unit regrouped by the unit the
    /// restored count places each key in. They are only counted here, and no checkpoint namespace is
    /// published.
    async fn validate_regrouped_materialized(
        &self,
        domain: &PlannedDomain,
        archive: &VerifiedArchive,
        scheduled: &ScheduledDomain,
    ) -> Result<(), Report<RestoreRefusal>> {
        let states = archive.states_for(&domain.source);
        let partitions =
            RestoredPartitions::of(scheduled, states).change_context(RestoreRefusal::Plan)?;
        let relays = ArchivedMaterializedUnit::of_divided_relays(states, &partitions);
        for (reference, mut archived) in relays {
            nervix_primitives::task::consume_budget().await;
            let refusal = || RestoreRefusal::MaterializedState {
                domain: domain.source.clone(),
                entity: reference.identifier.clone(),
            };
            let Some(node) = partitions.divided(&reference) else {
                continue;
            };
            let Some(schema) = domain.materialized_schemas.get(&reference.identifier) else {
                continue;
            };
            let declarations = Arc::new(
                RestoredParametrizations::of(&scheduled.schedule, &reference)
                    .change_context_lazy(refusal)?,
            );
            for unit in node.placement.units.keys() {
                nervix_primitives::task::consume_budget().await;
                archived.sort_by_key(|source| source.descriptor.unit != *unit);
                let conversion = RegroupedMaterializedConversion {
                    executor: self.inner.runtime.executor(),
                    archive,
                    archived: &archived,
                    target: RegroupTarget { unit: *unit, node },
                    schema: schema.clone(),
                    declarations: declarations.clone(),
                };
                check(self.inner.runtime.snapshot_staging(), &conversion)
                    .await
                    .change_context_lazy(refusal)?;
            }
        }
        Ok(())
    }

    /// Validates the conversion installation runs for every archived deduplicator keyspace, window and
    /// inferencer state the restored schedule installs. They are only counted here, and no checkpoint
    /// namespace is published.
    async fn validate_branch_states(
        &self,
        domain: &PlannedDomain,
        archive: &VerifiedArchive,
        room: &ConversionRoom,
        scheduled: Option<&ScheduledDomain>,
    ) -> Result<(), Report<RestoreRefusal>> {
        let executor = self.inner.runtime.executor();
        let staging = self.inner.runtime.snapshot_staging();
        let mut lifecycles = Vec::new();
        for archived in archive.states_for(&domain.source) {
            if let DescribedRuntimeState::BranchLifecycle { lifecycle, .. } = archived {
                lifecycles.push(lifecycle);
            }
        }
        for archived in archive.states_for(&domain.source) {
            nervix_primitives::task::consume_budget().await;
            let refusal = |entity: &nervix_models::ModelName| RestoreRefusal::BranchState {
                domain: domain.source.clone(),
                entity: entity.clone(),
            };
            match archived {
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
                    .change_context_lazy(|| refusal(&descriptor.entity))?;
                    check(staging, &conversion)
                        .await
                        .change_context_lazy(|| refusal(&descriptor.entity))?;
                }
                DescribedRuntimeState::Deduplicator {
                    descriptor, groups, ..
                } => {
                    let reference = nervix_models::NodeRef::new(
                        nervix_models::ModelKind::Deduplicator,
                        descriptor.entity.clone(),
                    );
                    let placed = scheduled.and_then(|scheduled| scheduled.node(&reference));
                    let Some(PlacedNode { node, placement }) = placed else {
                        continue;
                    };
                    // A parametrizer's partitions place an archived key in the unit the restored
                    // count gives it, whichever unit archived it.
                    if node.schema_fingerprint != descriptor.schema
                        || (placement.unit(descriptor.unit).is_none()
                            && node.partition_parametrizer().is_none())
                    {
                        continue;
                    }
                    let Some(key_schema) =
                        domain.branch_state_schemas.deduplicator(&descriptor.entity)
                    else {
                        continue;
                    };
                    if deduplicator_skip_reason(descriptor, lifecycles.iter().copied()).is_some() {
                        continue;
                    }
                    let conversion = KeyspaceConversion {
                        archive,
                        room,
                        descriptor,
                        groups,
                        key_schema,
                    };
                    check(staging, &conversion)
                        .await
                        .change_context_lazy(|| refusal(&descriptor.entity))?;
                }
                DescribedRuntimeState::Window {
                    descriptor, groups, ..
                } => {
                    let reference = nervix_models::NodeRef::new(
                        nervix_models::ModelKind::WindowProcessor,
                        descriptor.entity.clone(),
                    );
                    let placed = scheduled.and_then(|scheduled| scheduled.node(&reference));
                    let Some(placed) = placed else {
                        continue;
                    };
                    if placed.node.schema_fingerprint != descriptor.schema {
                        continue;
                    }
                    let Some(window) = domain.branch_state_schemas.window(&descriptor.entity)
                    else {
                        continue;
                    };
                    if window
                        .skip_of(descriptor, lifecycles.iter().copied())
                        .is_some()
                    {
                        continue;
                    }
                    let conversion =
                        WindowStateConversion::of(executor, archive, descriptor, groups, window)
                            .change_context_lazy(|| refusal(&descriptor.entity))?;
                    check(staging, &conversion)
                        .await
                        .change_context_lazy(|| refusal(&descriptor.entity))?;
                }
                DescribedRuntimeState::Wasm { .. }
                | DescribedRuntimeState::KafkaOffsets { .. }
                | DescribedRuntimeState::BranchLifecycle { .. }
                | DescribedRuntimeState::Materialized { .. } => {}
            }
        }
        Ok(())
    }
}

/// `domain`'s models as the statements that create them, in archive order.
pub(super) fn create_statements(domain: &PlannedDomain) -> Vec<Statement> {
    let mut statements = Vec::with_capacity(domain.models.len());
    for model in &domain.models {
        let requested = model.clone().try_map_resource_versions(|_, version| {
            Ok::<_, std::convert::Infallible>(RequestedResourceVersion::Number(version))
        });
        let body = match requested {
            Ok(body) => body,
            Err(never) => match never {},
        };
        statements.push(Statement::Create(CreateStatement::new(
            Box::new(body),
            false,
        )));
    }
    statements
}

/// The upload outcomes planning reads for a restored domain: exactly its imported versions, each
/// completed.
fn completed_uploads(
    owner: &UserName,
    domain: &PlannedDomain,
) -> Result<ResourceUploads, Report<ResourceUploadsError>> {
    let uploads = domain.versions.iter().map(|version| ResourceUpload {
        key: restored_upload_key(owner, &version.resource.id),
        version: version.resource.id.version,
        state: ResourceUploadState::Completed {
            root_checksum: version.resource.root_checksum.clone(),
            outcome_revision: 0,
        },
    });
    ResourceUploads::try_from_uploads(uploads)
}

/// Parses the models of `domain`, which must be one `CREATE` of a model per statement.
fn parse_models(
    domain: &DomainName,
    text: &str,
) -> Result<Vec<Model<RequestedResourceVersion>>, Report<RestoreRefusal>> {
    let statements = match parse_client_statement_sources(text) {
        Ok(statements) => statements,
        Err(error) => {
            let offset = match error.current_context().diagnostics().first() {
                Some(diagnostic) => diagnostic.span.start,
                None => text.len(),
            };
            let line = line_at(text, offset);
            return Err(error.change_context(RestoreRefusal::ModelsDoNotParse {
                domain: domain.clone(),
                line,
            }));
        }
    };
    let mut models = Vec::with_capacity(statements.len());
    for (index, parsed) in statements.into_iter().enumerate() {
        let statement = index
            .checked_add(1)
            .assured("a statement's index is below the length of the list that holds it");
        let not_a_model = || RestoreRefusal::NotAModel {
            domain: domain.clone(),
            statement,
            line: line_at(text, parsed.span.start),
        };
        let ClientStatement::Server(Statement::Create(create)) = parsed.statement else {
            return Err(Report::new(not_a_model()));
        };
        if create.if_not_exists {
            return Err(Report::new(not_a_model()));
        }
        models.push(*create.body);
    }
    Ok(models)
}

/// The one-based line the byte at `offset` falls on in `text`. A line break is one byte that no
/// multi-byte character contains, so counting the breaks before any byte offset is exact.
fn line_at(text: &str, offset: usize) -> usize {
    let mut breaks = 0_usize;
    for byte in text.as_bytes().iter().take(offset) {
        if *byte == b'\n' {
            breaks = breaks
                .checked_add(1)
                .assured("a text holds fewer line breaks than usize counts");
        }
    }
    breaks
        .checked_add(1)
        .assured("a text holds fewer line breaks than usize counts")
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {

    use super::*;

    fn domain() -> DomainName {
        DomainName::parse("prod").assured("the test domain is a valid literal name")
    }

    fn refused(text: &str) -> Report<RestoreRefusal> {
        match parse_models(&domain(), text) {
            Ok(models) => panic!("{} models parsed", models.len()),
            Err(refusal) => refusal,
        }
    }

    #[test]
    fn every_create_statement_of_a_domain_is_one_model() {
        let text = "CREATE SCHEMA order_event ( id I64 );\nCREATE RELAY orders SCHEMA order_event \
                    UNPARAMETRIZED;\n";
        let models = parse_models(&domain(), text).assured("the test models parse");
        assert_eq!(models.len(), 2);
    }

    #[test]
    fn text_that_does_not_parse_is_refused_naming_its_domain_and_line() {
        let text = "CREATE SCHEMA order_event ( id I64 );\nCREATE RELAY orders SCHEMA;\n";
        let refusal = refused(text);
        let RestoreRefusal::ModelsDoNotParse { domain, line } = refusal.current_context() else {
            panic!("the text does not parse: {refusal:?}");
        };
        assert_eq!(domain.as_str(), "prod");
        assert_eq!(*line, 2);
    }

    #[test]
    fn a_statement_that_creates_no_model_is_refused_naming_its_position() {
        let text = "CREATE SCHEMA order_event ( id I64 );\n\nSTART;\n";
        let refusal = refused(text);
        let RestoreRefusal::NotAModel {
            domain,
            statement,
            line,
        } = refusal.current_context()
        else {
            panic!("the second statement creates no model: {refusal:?}");
        };
        assert_eq!(domain.as_str(), "prod");
        assert_eq!(*statement, 2);
        assert_eq!(*line, 3);
    }

    #[test]
    fn a_create_that_tolerates_an_existing_model_is_refused() {
        let text = "CREATE IF NOT EXISTS SCHEMA order_event ( id I64 );\n";
        let refusal = refused(text);
        let RestoreRefusal::NotAModel { statement, .. } = refusal.current_context() else {
            panic!("an archive creates every model exactly: {refusal:?}");
        };
        assert_eq!(*statement, 1);
    }

    #[test]
    fn a_line_is_counted_in_bytes_across_multi_byte_characters() {
        let text = "é\nü\nx";
        assert_eq!(line_at(text, 0), 1);
        assert_eq!(line_at(text, 1), 1);
        assert_eq!(line_at(text, 3), 2);
        assert_eq!(line_at(text, 6), 3);
        assert_eq!(line_at(text, 600), 3);
    }
}
