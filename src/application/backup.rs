//! Capturing domain configuration and runtime checkpoints into a public archive.
//!
//! Layer: control plane.
//!
//! - **Owns.** Executing an admitted `BACKUP`: establishing each domain cut, reading its coherent
//!   applied configuration and owner checkpoints, planning and measuring archive sections,
//!   assembling the archive in the staging area and starting over once every node has room for it,
//!   retaining it for download under the backup's execution reference, and reporting the resulting
//!   cut and archive summary.
//! - **Depends on.** Consensus for the capture and the command execution record, the registry's
//!   creation order, the resource store for version archives, the runtime's staging area, the
//!   archive format, and the language layer to parse the rendered Plexus back.
//! - **Must not know.** How a download travels to a client, or how a client stores the archive.
//!
//! A normal backup leases one domain at a time and pauses a running one for its state cut. It
//! resumes and releases the lease before it receives that domain's staged sections from the nodes
//! that captured them. Configuration-only and live captures have their own explicit cut semantics.
//! A live capture holds nothing and is taken again until its domain held still.
//!
//! Every captured or received section is written once. Sections captured on this node stay in
//! their own files; sections received from other nodes and the bytes between sections share one
//! file.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

mod assembly;
mod branch_state_sections;
mod captured_sections;
pub(in crate::application) mod captures;
pub(in crate::application) mod cut_progress;
pub(in crate::application) mod cut_reach;
mod cut_wait;
#[cfg(test)]
mod failure_tests;
mod inferencer_state_sections;
pub(in crate::application) mod interconnect;
mod live_cut;
#[cfg(all(test, feature = "testing"))]
mod live_cut_tests;
mod materialized_sections;
mod native_metadata_sections;
mod partition_copies;
pub(in crate::application) mod restore_storage;
pub(in crate::application) mod retained;
mod staging_room;
#[cfg(all(test, feature = "testing"))]
mod staging_tests;
mod state_sections;
mod stored_materialized_sections;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    time::Duration,
};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_backup::{
    ArchiveLayout, ArchivePiece, ArchiveScope, BackupManifest, DomainCapture, RaftLogPosition,
    SectionContent, SectionDigest, SectionDigester, SectionEntry, SectionPath,
};
use nervix_consensus::{
    CommandExecution, ConfigurationCapture, ConsensusError, LeadershipObservation,
};
use nervix_execution::{BudgetedBuffer, ChargedBytes, DataKind, Executor};
use nervix_models::{
    ArchiveDigest, Backup, BackupArchiveSummary, BackupCapture, BackupCut, BackupDomainSummary,
    BackupQuiesceCounters, BackupResources, BackupScope, ClusterNodeName,
    CommandExecutionReference, CoordinationIdentity, DomainName, DomainStatus, IngestorName,
    ModelKind, ModelName, NodeRef, NodeUnitRef, PLEXUS_LANGUAGE_VERSION, ResourceId, ResourceName,
    ScheduledDomain, Timestamp,
};
use thiserror::Error;
use tracing::{debug, info};

use self::{
    assembly::{PlannedContent, PlannedScope, PlannedSection, plan_sections},
    captured_sections::PlacedSection,
    cut_progress::{CaptureContext, CheckpointWaits, CompletedPhases, CutPhase, CutProgress},
    cut_reach::{CutReach, RequiredNode},
    cut_wait::CutWait,
    interconnect::{
        CaptureDomainStateRequest, CaptureInventoryRequest, CapturePurpose,
        CapturedSectionInventory, DomainStateCapture, FetchCapturedSection,
        ReleaseCapturedSections, ReleasedCapture,
    },
    retained::{ArchiveBytes, ArchiveReadFailure, RetainedArtifact, RetainedBackups},
    staging_room::{BackupNeeds, CountedFiles, RoomClaims},
};
use super::{
    command_result::{CommandDiagnostic, CommandDisposition, CommandResult, OutcomeUnknownCause},
    domain_clock::current_timestamp,
    domain_lifecycle::{DomainAlterError, DomainDrainMode},
    model_mutation::{command_error, command_ok},
    session_service::SessionServiceImpl,
};
use crate::runtime::{
    SnapshotStagingError, StagedAssembly, StagedAssemblyBuilder, StagedAssemblyReader,
    StagedVolumeWriter, VolumePart,
};

/// The archives this node's backups retain, as the server stages them.
pub(in crate::application) type ServerRetainedBackups = RetainedBackups<StagedAssembly>;

/// Why a backup failed. No variant carries archive contents: an archive holds secrets, password
/// hashes and payload data, and a diagnostic names only where the failure is.
#[derive(Debug, Error)]
pub(in crate::application) enum BackupError {
    #[error("the capture has no committed cluster policy")]
    ClusterParametersUnseeded,
    #[error("the cluster has not installed its permanent identity")]
    NoClusterIdentity,
    #[error("the cluster has applied no configuration to back up yet")]
    NoConfiguration,
    #[error("no active domain selected")]
    NoActiveDomain,
    #[error("domain '{domain}' does not exist")]
    DomainNotFound { domain: DomainName },
    #[error("the committed models of domain '{domain}' do not form a valid graph")]
    InvalidModels { domain: DomainName },
    #[error("the committed models of domain '{domain}' could not be rendered as Plexus")]
    Rendering { domain: DomainName },
    #[error(
        "the Plexus rendered for domain '{domain}' does not parse back to its committed models"
    )]
    Verification { domain: DomainName },
    #[error("the clock mapping of domain '{domain}' cannot be projected to the capture time")]
    ClockProjection { domain: DomainName },
    #[error("the catalog of resource '{resource}' in domain '{domain}' has no next version")]
    InvalidCatalog {
        domain: DomainName,
        resource: ResourceName,
    },
    #[error(
        "version {version} of resource '{resource}' in domain '{domain}' is not installed on this \
         node"
    )]
    ResourceUnavailable {
        domain: DomainName,
        resource: ResourceName,
        version: NonZeroU64,
    },
    #[error(
        "version {version} of resource '{resource}' in domain '{domain}' does not match its \
         catalog entry"
    )]
    ResourceMismatch {
        domain: DomainName,
        resource: ResourceName,
        version: NonZeroU64,
    },
    #[error("an archive record could not be encoded")]
    Encoding,
    #[error("the archive could not be staged on this node")]
    Staging,
    #[error("the backup's execution reference names no time its retry validity starts from")]
    RetryWindow,
    #[error("the backup's command execution no longer names its owner")]
    MissingOwner,
    #[error("the backup's command execution has no request digest")]
    MissingRequestDigest,
    #[error("the backup could not be given an identity its nodes keep their captures under")]
    Coordination,
    #[error("copies of archived state for '{entity}' in domain '{domain}' have equal authority")]
    AmbiguousPartitionCopy {
        domain: DomainName,
        entity: ModelName,
    },
    #[error(
        "timed out waiting to capture domain '{domain}': phase={phase}, elapsed={elapsed:?}, \
         phase_elapsed={phase_elapsed:?}, completed={completed}"
    )]
    CaptureTimeout {
        domain: DomainName,
        phase: CutPhase,
        elapsed: Duration,
        phase_elapsed: Duration,
        completed: CompletedPhases,
    },
    #[error(
        "the checkpoint of {} '{}'{} on node '{node}' did not answer",
        .member.node.kind.as_str(), .member.node.identifier.as_str(), .member.unit.label_suffix()
    )]
    CheckpointUnanswered {
        node: ClusterNodeName,
        member: NodeUnitRef,
    },
    #[error("failed to capture domain '{domain}': {reason}")]
    CaptureDomain { domain: DomainName, reason: String },
    #[error(
        "node '{node}', the scheduled owner of {kind} '{name}' in domain '{domain}', is not live, \
         so the cut cannot capture its state",
        kind = .entity.kind.as_str(),
        name = .entity.identifier.as_str()
    )]
    StateOwnerUnreachable {
        domain: DomainName,
        entity: NodeRef,
        node: ClusterNodeName,
    },
    #[error(
        "node '{node}', which runs {kind} '{name}' of domain '{domain}', is not live, so the \
         quiesced cut cannot drain its work",
        kind = .entity.kind.as_str(),
        name = .entity.identifier.as_str()
    )]
    ExecutorUnreachable {
        domain: DomainName,
        entity: NodeRef,
        node: ClusterNodeName,
    },
    #[error(
        "{kind} '{name}' of domain '{domain}' is placed on no node, so the cut cannot capture its \
         state",
        kind = .entity.kind.as_str(),
        name = .entity.identifier.as_str()
    )]
    StateUnplaced { domain: DomainName, entity: NodeRef },
    #[error("backup coordinator lost its leader tenure while capturing domain '{domain}'")]
    CoordinatorChanged { domain: DomainName },
    #[error("backup coordinator lost its leader tenure while it waited for staging room")]
    TenureLostBeforeCapture,
    /// Ends one attempt. The backup starts over once every node promised it the room.
    #[error("the staging area of node '{node}' has no room for the backup now")]
    StagingRoomShort { node: ClusterNodeName },
    #[error(
        "the backup needs at least {needed} MiB of staging space on node '{node}', whose whole \
         staging area holds {area} MiB"
    )]
    LargerThanStagingArea {
        node: ClusterNodeName,
        needed: u64,
        area: u64,
    },
    #[error("node '{node}' could not promise the backup its staging room")]
    StagingRoomRefused { node: ClusterNodeName },
    #[error("the backup's retry validity ended while it waited for staging room on node '{node}'")]
    StagingRoomWaitExpired { node: ClusterNodeName },
    #[error("quiesce counters of domain '{domain}' overflowed or regressed during its cut")]
    QuiesceCounters { domain: DomainName },
}

impl BackupError {
    fn state_owner_unreachable(domain: &DomainName, unreached: RequiredNode) -> Self {
        Self::StateOwnerUnreachable {
            domain: domain.clone(),
            entity: unreached.entity,
            node: unreached.node,
        }
    }

    fn executor_unreachable(domain: &DomainName, unreached: RequiredNode) -> Self {
        Self::ExecutorUnreachable {
            domain: domain.clone(),
            entity: unreached.entity,
            node: unreached.node,
        }
    }

    fn state_unplaced(domain: &DomainName, entity: &NodeRef) -> Self {
        Self::StateUnplaced {
            domain: domain.clone(),
            entity: entity.clone(),
        }
    }
}

impl RetainedArtifact for StagedAssembly {
    fn length(&self) -> u64 {
        StagedAssembly::length(self)
    }

    fn digest(&self) -> [u8; 32] {
        StagedAssembly::digest(self)
    }
}

impl ArchiveBytes for StagedAssemblyReader {
    type Chunk = ChargedBytes;

    async fn next_chunk(
        &mut self,
        limit: u64,
    ) -> Result<Option<ChargedBytes>, Report<ArchiveReadFailure>> {
        StagedAssemblyReader::next_chunk(self, limit)
            .await
            .change_context(ArchiveReadFailure)
    }
}

/// One planned section, measured: its manifest entry, and where its bytes come from.
struct MeasuredSection {
    entry: SectionEntry,
    domain: Option<DomainName>,
    source: SectionSource,
}

/// Where a measured section's bytes come from when the archive is written.
enum SectionSource {
    Held(Vec<u8>),
    ResourceArchive(ResourceId),
    /// The archive takes the section from the file this node captured it into.
    Captured(PlacedSection),
    /// The archive takes the section from the archive's own file, where it was received from
    /// another node.
    Received(VolumePart),
}

/// What holds a domain still while its owners capture it.
#[derive(Clone, Copy)]
enum CaptureHold<'a> {
    /// The cut's lease and pause: each owner forces its publications and closes the capture fence.
    Quiesced(&'a CheckpointWaits),
    /// The cut's lease over a stopped domain: each owner reads its stored checkpoints.
    Stopped,
    /// Nothing: each owner reads its latest published checkpoints. The cut finds a change that
    /// committed meanwhile once the owners answered, and is then taken again.
    Live,
}

impl CaptureHold<'_> {
    /// Whether the owners capture a quiesced cut.
    fn is_quiesced(self) -> bool {
        match self {
            Self::Quiesced(_) => true,
            Self::Stopped | Self::Live => false,
        }
    }
}

/// One pass over what a backup captures: the identity every node keeps its share under, what the
/// nodes do with it, and the nodes that may keep something for the pass.
struct CapturePass {
    coordination: CoordinationIdentity,
    purpose: CapturePurpose,
    reached: BTreeSet<ClusterNodeName>,
    /// The node that runs the pass.
    service: SessionServiceImpl,
}

impl Drop for CapturePass {
    /// This node gives back what it keeps for a pass it runs itself, however the pass ends. A stop
    /// of the node cuts a backup off where it stands, and nothing else would give its room back
    /// while the node finishes the work that may wait for it.
    fn drop(&mut self) {
        self.service
            .release_staged_backup_sections(ReleaseCapturedSections {
                coordination: self.coordination.clone(),
                released: ReleasedCapture::Everything,
            });
    }
}

/// One node's share of a domain's cut, as the node answered for it.
struct OwnerShare {
    node: ClusterNodeName,
    domain: DomainName,
    answer: DomainStateCapture,
    sections: Vec<CapturedSectionInventory>,
}

/// What the scheduled state owners of one cut answered.
#[derive(Default)]
struct OwnerCaptures {
    /// Every owner that was asked. One that failed can hold what it staged all the same, when only
    /// its answer was lost.
    asked: BTreeSet<ClusterNodeName>,
    /// The share of every owner that captured its state.
    shares: Vec<OwnerShare>,
    /// Why the cut lacks an owner's state: the first owner's failure, or the refusal that kept every
    /// owner from being asked. An owner logs its own failure, so the others are not kept.
    failure: Option<Report<BackupError>>,
}

impl OwnerCaptures {
    /// A cut that asked no owner.
    fn refused(failure: Report<BackupError>) -> Self {
        Self {
            failure: Some(failure),
            ..Self::default()
        }
    }

    /// What every owner captured, for a cut nothing can change while they capture it.
    fn complete(self) -> error_stack::Result<Vec<OwnerShare>, BackupError> {
        match self.failure {
            Some(failure) => Err(failure),
            None => Ok(self.shares),
        }
    }
}

/// One domain at its cut: the configuration read there, and every owner's share of its state.
struct CapturedDomain {
    capture: ConfigurationCapture,
    cut: BackupCut,
    captured_at: Timestamp,
    shares: Vec<OwnerShare>,
}

impl CapturedDomain {
    /// A domain a backup takes the configuration of alone.
    fn configuration_only(capture: ConfigurationCapture, captured_at: Timestamp) -> Self {
        Self {
            capture,
            cut: BackupCut::ConfigurationOnly,
            captured_at,
            shares: Vec::new(),
        }
    }
}

/// A complete archive, and what its backup reports about it.
struct AssembledBackup {
    archive: StagedAssembly,
    summary: BackupArchiveSummary,
}

impl SessionServiceImpl {
    /// Executes the admitted `backup` that `execution` records, and reports the archive it
    /// assembled.
    pub(in crate::application) async fn execute_backup(
        &self,
        execution: &CommandExecution,
        backup: Backup,
    ) -> CommandResult {
        match self.assemble_backup(execution, &backup).await {
            Ok(summary) => {
                let message = backup_message(&backup, &summary);
                CommandResult {
                    backup: Some(Box::new(summary)),
                    ..command_ok(message)
                }
            }
            Err(report) => {
                tracing::warn!(
                    execution = %execution.reference,
                    error = %format_args!("{report:#}"),
                    "backup attempt failed"
                );
                self.backup_error_response(&execution.reference, report)
                    .await
            }
        }
    }

    /// Authority lost during an admitted cut leaves its execution applying. A cut whose budget
    /// expired remains a terminal refusal, including a lease wait that last met a lapsed lease.
    async fn backup_error_response(
        &self,
        reference: &CommandExecutionReference,
        report: Report<BackupError>,
    ) -> CommandResult {
        let message = match backup_failure_kind(&report) {
            BackupFailureKind::Definitive | BackupFailureKind::ShortOfRoom => {
                let message = format!("backup failed: {report:#}");
                return CommandResult {
                    diagnostics: vec![CommandDiagnostic::unlocated(message.clone())],
                    ..command_error(message)
                };
            }
            BackupFailureKind::LeadershipLost(observed) => {
                let redirect = self.redirect_to_leader(observed.clone()).await;
                format!(
                    "{} while backup execution reference '{reference}' was applying: {report:#}; \
                     retry it with the same reference to learn its outcome",
                    redirect.leadership_change()
                )
            }
            BackupFailureKind::CoordinatorChanged => format!(
                "backup execution reference '{reference}' lost its coordinator: {report:#}; retry \
                 it with the same reference to learn its outcome"
            ),
        };
        CommandResult {
            diagnostics: vec![CommandDiagnostic::unlocated(message.clone())],
            ..CommandResult::new(
                CommandDisposition::OutcomeUnknown(OutcomeUnknownCause::LeadershipLost),
                message,
            )
        }
    }

    /// Assembles the archive of an admitted backup, and retains it for its download.
    ///
    /// The first attempt takes staging room only where it is free, so a backup waits for nobody
    /// while the nodes have room. An attempt that finds a staging area full gives everything back,
    /// on every node. The backup then counts its files without staging any, waits until each node
    /// promised the room for them, and starts over. It holds no file and no domain while it waits.
    async fn assemble_backup(
        &self,
        execution: &CommandExecution,
        backup: &Backup,
    ) -> error_stack::Result<BackupArchiveSummary, BackupError> {
        let Some(owner) = execution.owner() else {
            return Err(Report::new(BackupError::MissingOwner));
        };
        let retained_until = self.backup_retained_until(execution)?;
        let mut claims = None;
        let assembled = loop {
            nervix_primitives::task::consume_budget().await;
            let mut pass = self.begin_capture_pass(CapturePurpose::Stage)?;
            let attempt = self
                .attempt_backup(
                    execution,
                    backup,
                    claims.as_ref(),
                    retained_until,
                    &mut pass,
                )
                .await;
            self.end_capture_pass(pass).await;
            let short = match attempt {
                Ok(assembled) => break assembled,
                Err(report) => {
                    let BackupError::StagingRoomShort { node } = report.current_context() else {
                        return Err(report);
                    };
                    info!(
                        execution_reference = %execution.reference,
                        error = %format_args!("{report:#}"),
                        "a backup starts over once every node has staging room for it"
                    );
                    node.clone()
                }
            };
            let needs = self.count_backup(execution, backup).await?;
            claims = Some(needs.claims_after(claims.as_ref(), &short)?);
        };
        let AssembledBackup { archive, summary } = assembled;
        self.inner.retained_backups.retain(
            execution.reference.clone(),
            owner,
            retained_until,
            archive,
        );
        Ok(summary)
    }

    /// One attempt at the archive, under the room `claims` names on every node where an earlier
    /// attempt fell short. What it staged under `pass` elsewhere is given back by the time it ends.
    async fn attempt_backup(
        &self,
        execution: &CommandExecution,
        backup: &Backup,
        claims: Option<&RoomClaims>,
        retained_until: Timestamp,
        pass: &mut CapturePass,
    ) -> error_stack::Result<AssembledBackup, BackupError> {
        if let Some(claims) = claims {
            self.claim_backup_room(claims, retained_until, pass).await?;
        }
        let Some(initial_capture) = self.inner.consensus.configuration_capture().await else {
            return Err(Report::new(BackupError::NoConfiguration));
        };
        let captured_at = current_timestamp();
        let planned_scope = resolve_scope(&backup.scope, execution, &initial_capture)?;
        let mut sections = Vec::new();
        if planned_scope.with_users() {
            let planned = plan_sections(
                &initial_capture,
                &PlannedScope::users(),
                backup.resources,
                captured_at,
            )?;
            sections.extend(self.measure_sections(planned).await?);
        }
        let mut archive_volume = self.backup_volume(pass);
        let mut captures = Vec::with_capacity(planned_scope.domains.len());
        let mut domains = planned_scope.domains.iter().peekable();
        while let Some(domain) = domains.next() {
            nervix_primitives::task::consume_budget().await;
            let captured = self
                .capture_backup_domain(
                    execution,
                    backup.capture,
                    domain,
                    &initial_capture,
                    captured_at,
                    pass,
                )
                .await?;
            let planned = plan_sections(
                &captured.capture,
                &PlannedScope::domain(domain),
                backup.resources,
                captured.captured_at,
            )?;
            sections.extend(self.measure_sections(planned).await?);
            let gathered = self
                .gather_captured_sections(&captured.shares, pass, &mut archive_volume)
                .await;
            // Whatever the transfer came to, its owners release what they still have staged of the
            // domain, and after the last domain all they keep for the backup, so their staging
            // room is free again while this node assembles the archive.
            if domains.peek().is_some() {
                self.release_captured_domain(domain, &captured.shares, pass)
                    .await;
            } else {
                self.release_other_nodes(pass).await;
            }
            let mut gathered = gathered?;
            if matches!(captured.cut, BackupCut::Quiesced { .. })
                && let Some(scheduled) = captured.capture.schedule.domain(domain)
            {
                gathered =
                    partition_copies::keep_one_copy(self, scheduled, &mut archive_volume, gathered)
                        .await?;
            }
            sections.extend(gathered);
            captures.push(domain_capture(&captured.capture, domain, captured.cut)?);
        }
        let entries = sections
            .iter()
            .map(|section| section.entry.clone())
            .collect();
        let layout = self
            .archive_layout(
                backup,
                planned_scope.scope.clone(),
                captured_at,
                captures.clone(),
                entries,
            )
            .await?;
        let archive = self
            .stage_archive(&layout, sections.as_slice(), archive_volume)
            .await?;
        let Some(total_bytes) = NonZeroU64::new(archive.length()) else {
            return Err(Report::new(BackupError::Staging));
        };
        let summary = BackupArchiveSummary {
            total_bytes,
            digest: ArchiveDigest::from_bytes(archive.digest()),
            captured_at,
            retained_until,
            resources: backup.resources,
            users: users_count(&planned_scope, &initial_capture),
            domains: domain_summaries(&captures, &sections),
        };
        info!(
            execution_reference = %execution.reference,
            archive_bytes = total_bytes.get(),
            domains = summary.domains.len(),
            "assembled backup archive"
        );
        Ok(AssembledBackup { archive, summary })
    }

    /// Counts what `backup` writes on every node, by capturing and planning all of it without
    /// staging any. No domain is held still for the count: the attempt after it captures what the
    /// domains hold by then.
    async fn count_backup(
        &self,
        execution: &CommandExecution,
        backup: &Backup,
    ) -> error_stack::Result<BackupNeeds, BackupError> {
        let mut pass = self.begin_capture_pass(CapturePurpose::Measure)?;
        let counted = self.count_backup_in(execution, backup, &mut pass).await;
        self.end_capture_pass(pass).await;
        counted
    }

    async fn count_backup_in(
        &self,
        execution: &CommandExecution,
        backup: &Backup,
        pass: &mut CapturePass,
    ) -> error_stack::Result<BackupNeeds, BackupError> {
        let Some(initial) = self.inner.consensus.configuration_capture().await else {
            return Err(Report::new(BackupError::NoConfiguration));
        };
        let captured_at = current_timestamp();
        let planned_scope = resolve_scope(&backup.scope, execution, &initial)?;
        let mut files = CountedFiles::default();
        let mut sections = Vec::new();
        let mut captured_bytes = 0_u64;
        if planned_scope.with_users() {
            let planned = plan_sections(
                &initial,
                &PlannedScope::users(),
                backup.resources,
                captured_at,
            )?;
            for section in self.measure_sections(planned).await? {
                sections.push(section.entry);
            }
        }
        let mut captures = Vec::with_capacity(planned_scope.domains.len());
        for domain in &planned_scope.domains {
            nervix_primitives::task::consume_budget().await;
            let counted = match self.state_capture_budget(backup.capture) {
                Some(budget) => {
                    self.capture_live_domain(&execution.reference, domain, budget, pass)
                        .await?
                }
                None => CapturedDomain::configuration_only(initial.clone(), captured_at),
            };
            let planned = plan_sections(
                &counted.capture,
                &PlannedScope::domain(domain),
                backup.resources,
                counted.captured_at,
            )?;
            for section in self.measure_sections(planned).await? {
                sections.push(section.entry);
            }
            for share in &counted.shares {
                let DomainStateCapture::Measured { room } = share.answer else {
                    return Err(Report::new(BackupError::CaptureDomain {
                        domain: domain.clone(),
                        reason: "an owner staged state it was only asked to count".to_string(),
                    }));
                };
                if &share.node == self.inner.consensus.local_node_id() {
                    files.own_share(room);
                } else {
                    files.received_share(&share.node, room);
                }
                for section in &share.sections {
                    captured_bytes = captured_bytes
                        .checked_add(section.length)
                        .ok_or_else(|| Report::new(BackupError::Encoding))?;
                    sections.push(captured_entry(domain, section)?);
                }
            }
            captures.push(domain_capture(&counted.capture, domain, counted.cut)?);
        }
        let layout = self
            .archive_layout(backup, planned_scope.scope, captured_at, captures, sections)
            .await?;
        let frame_bytes = layout
            .total_bytes()
            .checked_sub(captured_bytes)
            .verified("the layout counted every captured section it was built from");
        Ok(files.framed(
            self.inner.consensus.local_node_id().clone(),
            frame_bytes,
            self.inner.runtime.snapshot_staging().area_bytes(),
        ))
    }

    /// How long the owners of a domain have to count its state, or none when the backup reads no
    /// state. It is the longer of what the backup's own cut has and what a live cut has.
    fn state_capture_budget(&self, capture: BackupCapture) -> Option<Duration> {
        let uncut = self.inner.runtime.domain_drain_timeout();
        match capture {
            BackupCapture::ConfigurationOnly => None,
            BackupCapture::Live => Some(uncut),
            BackupCapture::Quiesced { timeout } => Some(timeout.unwrap_or(uncut).max(uncut)),
        }
    }

    /// Lays out an archive of `sections`, taken from the cuts `captures`.
    async fn archive_layout(
        &self,
        backup: &Backup,
        scope: ArchiveScope,
        captured_at: Timestamp,
        captures: Vec<DomainCapture>,
        sections: Vec<SectionEntry>,
    ) -> error_stack::Result<ArchiveLayout, BackupError> {
        let manifest = BackupManifest {
            producer_version: env!("CARGO_PKG_VERSION").to_string(),
            language_version: PLEXUS_LANGUAGE_VERSION.to_string(),
            cluster_id: self.inner.cluster.cluster_id().await,
            cluster_uid: self
                .inner
                .consensus
                .cluster_identity()
                .ok_or_else(|| Report::new(BackupError::NoClusterIdentity))?
                .cluster_uid,
            captured_at,
            scope,
            resources: backup.resources,
            domains: captures,
            sections,
        };
        ArchiveLayout::new(manifest).change_context(BackupError::Encoding)
    }

    /// Starts a pass over what a backup captures.
    fn begin_capture_pass(
        &self,
        purpose: CapturePurpose,
    ) -> error_stack::Result<CapturePass, BackupError> {
        let coordination = self
            .inner
            .interconnect
            .next_coordination_identity()
            .change_context(BackupError::Coordination)?;
        Ok(CapturePass {
            coordination,
            purpose,
            reached: BTreeSet::new(),
            service: self.clone(),
        })
    }

    /// Ends `pass`: every node it reached gives back what it still keeps for it.
    async fn end_capture_pass(&self, mut pass: CapturePass) {
        self.release_other_nodes(&mut pass).await;
    }

    /// Gives back what `pass` keeps on every node but this one, which may still assemble the archive
    /// and gives its own back once the pass goes.
    async fn release_other_nodes(&self, pass: &mut CapturePass) {
        let mut others = std::mem::take(&mut pass.reached);
        others.remove(self.inner.consensus.local_node_id());
        self.release_captures(pass, others, ReleasedCapture::Everything)
            .await;
    }

    /// Gives back what the owners of `shares` still have staged of `domain`.
    async fn release_captured_domain(
        &self,
        domain: &DomainName,
        shares: &[OwnerShare],
        pass: &CapturePass,
    ) {
        let mut owners = BTreeSet::new();
        for share in shares {
            if !share.sections.is_empty() {
                owners.insert(share.node.clone());
            }
        }
        self.release_captures(pass, owners, ReleasedCapture::Domain(domain.clone()))
            .await;
    }

    /// Asks `nodes` to give back what `pass` needs no longer there. Each request waits for its node
    /// for as long as the node lives. A node that left gave everything back with its run, and what
    /// a failed request leaves behind goes with the node's own sweep.
    async fn release_captures(
        &self,
        pass: &CapturePass,
        nodes: BTreeSet<ClusterNodeName>,
        released: ReleasedCapture,
    ) {
        futures_util::future::join_all(nodes.into_iter().map(|node| {
            let request = ReleaseCapturedSections {
                coordination: pass.coordination.clone(),
                released: released.clone(),
            };
            async move {
                if &node == self.inner.consensus.local_node_id() {
                    self.release_staged_backup_sections(request);
                    return;
                }
                if let Err(error) = self.inner.interconnect.request(&node, request).await {
                    debug!(
                        owner = %node,
                        error = %format_args!("{error:#}"),
                        "a node keeps the backup state it could not be asked to release"
                    );
                }
            }
        }))
        .await;
    }

    /// The empty file `pass` writes into on this node: within the room the node promised it, or
    /// within what is free now.
    fn backup_volume(&self, pass: &CapturePass) -> StagedVolumeWriter {
        let staging = self.inner.runtime.snapshot_staging();
        match self.inner.coordinated_captures.promised(&pass.coordination) {
            Some(claim) => staging.volume_in(claim),
            None => staging.volume(),
        }
    }

    /// What a step that failed in this node's staging area means for its backup: an area without
    /// room now ends the attempt, and anything else ends the backup with `failure`.
    fn staging_failure(
        &self,
        error: Report<SnapshotStagingError>,
        failure: BackupError,
    ) -> Report<BackupError> {
        if SnapshotStagingError::no_room_now_beneath(&error) {
            return error.change_context(BackupError::StagingRoomShort {
                node: self.inner.consensus.local_node_id().clone(),
            });
        }
        error.change_context(failure)
    }

    /// Reads one domain while its mutation lease prevents a concurrent configuration change.
    /// A stopped domain has no intake to quiesce. A live cut takes no lease and keeps intake running
    /// while its owners publish inference state and read current checkpoints; a change that commits
    /// meanwhile has it taken again. The quiesced path resumes before archive transfer begins.
    async fn capture_backup_domain(
        &self,
        execution: &CommandExecution,
        mode: BackupCapture,
        domain: &DomainName,
        initial: &ConfigurationCapture,
        initial_captured_at: Timestamp,
        pass: &mut CapturePass,
    ) -> error_stack::Result<CapturedDomain, BackupError> {
        match mode {
            BackupCapture::ConfigurationOnly => {
                return Ok(CapturedDomain::configuration_only(
                    initial.clone(),
                    initial_captured_at,
                ));
            }
            BackupCapture::Live => {
                return self
                    .capture_live_domain(
                        &execution.reference,
                        domain,
                        self.inner.runtime.domain_drain_timeout(),
                        pass,
                    )
                    .await;
            }
            BackupCapture::Quiesced { .. } => {}
        }
        let BackupCapture::Quiesced { timeout } = mode else {
            unreachable!()
        };
        let timeout = timeout.unwrap_or_else(|| self.inner.runtime.domain_drain_timeout());
        let started = nervix_primitives::time::Instant::now();
        let deadline = started + timeout;
        let mut progress = CutProgress::at(
            domain.clone(),
            CaptureContext::Coordinator {
                execution: execution.reference.clone(),
            },
            CutPhase::MutationLease,
            started,
        );
        let owner = execution
            .owner()
            .ok_or_else(|| Report::new(BackupError::MissingOwner))?;
        let digest = execution
            .request_digest()
            .ok_or_else(|| Report::new(BackupError::MissingRequestDigest))?;
        let coordinator_tenure = match self.inner.consensus.current_leader_tenure() {
            Some(tenure) if tenure.leader_id() == self.inner.consensus.local_node_id() => tenure,
            _ => {
                return Err(Report::new(BackupError::CoordinatorChanged {
                    domain: domain.clone(),
                }));
            }
        };
        let acquired = CutWait {
            consensus: &self.inner.consensus,
            tenure: &coordinator_tenure,
            domain,
            progress: &progress,
            deadline,
        }
        .acquire_lease(&execution.reference, owner, digest)
        .await?;
        let Some(mutation) = acquired.domain_mutation(domain).cloned() else {
            return Err(Report::new(BackupError::CaptureDomain {
                domain: domain.clone(),
                reason: "mutation lease was not recorded".to_string(),
            }));
        };
        let captured = async {
            progress.enter_within(CutPhase::ConfigurationRead, deadline)?;
            let before_cut = self
                .inner
                .consensus
                .configuration_capture()
                .await
                .ok_or_else(|| Report::new(BackupError::NoConfiguration))?;
            let Some(domain_state) = before_cut.domains.get(domain) else {
                return Err(Report::new(BackupError::DomainNotFound {
                    domain: domain.clone(),
                }));
            };
            if domain_state.status == DomainStatus::Stopped {
                progress.enter_within(CutPhase::Capture, deadline)?;
                #[cfg(feature = "testing")]
                self.inner
                    .runtime
                    .pause_backup_cut_if_armed(
                        domain,
                        crate::fault_injection::BackupCutBoundary::Capture,
                    )
                    .await;
                let domain_captured_at = current_timestamp();
                progress.enter_within(CutPhase::OwnerCapture, deadline)?;
                let shares = self
                    .capture_owner_state(domain, &before_cut, CaptureHold::Stopped, deadline, pass)
                    .await
                    .complete()?;
                progress.ensure_within(deadline)?;
                progress.log_completed();
                return Ok(CapturedDomain {
                    capture: before_cut,
                    cut: BackupCut::Stopped,
                    captured_at: domain_captured_at,
                    shares,
                });
            }
            progress.enter_within(CutPhase::AlterationGuard, deadline)?;
            #[cfg(feature = "testing")]
            self.inner
                .runtime
                .hold_backup_alteration_guard_if_armed(domain);
            let _alter_guard = CutWait {
                consensus: &self.inner.consensus,
                tenure: &coordinator_tenure,
                domain,
                progress: &progress,
                deadline,
            }
            .acquire_alteration_guard(&self.inner.runtime)
            .await?;
            #[cfg(feature = "testing")]
            self.inner
                .runtime
                .pause_backup_cut_if_armed(domain, crate::fault_injection::BackupCutBoundary::Lease)
                .await;
            progress.enter_within(CutPhase::Reach, deadline)?;
            let schedule = self.inner.consensus.current_schedule().await;
            self.refuse_unreached_quiesced_cut(domain, schedule.domain(domain))
                .await?;
            progress.enter_within(CutPhase::OpeningCounters, deadline)?;
            let before = nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                nervix_primitives::time::timeout_at(
                    deadline,
                    self.read_backup_quiesce_counters(domain, schedule.domain(domain)),
                )
            )
            .await
            .map_err(|_| Report::new(progress.timeout()))??;
            progress.enter_within(CutPhase::Drain, deadline)?;
            let engaged_at = current_timestamp();
            self.pause_and_drain_domain(
                domain,
                Some(&mutation),
                None,
                DomainDrainMode::Backup { deadline },
            )
            .await
            .map_err(|error| progress.drain_failure(error))?;
            let checkpoint_waits = CheckpointWaits::default();
            let cut_result = nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                nervix_primitives::time::timeout_at(deadline, async {
                    progress.enter_within(CutPhase::Capture, deadline)?;
                    #[cfg(feature = "testing")]
                    self.inner
                        .runtime
                        .pause_backup_cut_if_armed(
                            domain,
                            crate::fault_injection::BackupCutBoundary::Capture,
                        )
                        .await;
                    if self.inner.consensus.current_leader_tenure().as_ref()
                        != Some(&coordinator_tenure)
                    {
                        return Err(Report::new(BackupError::CoordinatorChanged {
                            domain: domain.clone(),
                        }));
                    }
                    progress.enter_within(CutPhase::ConfigurationCapture, deadline)?;
                    let capture = self
                        .inner
                        .consensus
                        .configuration_capture()
                        .await
                        .ok_or_else(|| Report::new(BackupError::NoConfiguration))?;
                    let domain_captured_at = current_timestamp();
                    progress.enter_within(CutPhase::OwnerCapture, deadline)?;
                    let shares = self
                        .capture_owner_state(
                            domain,
                            &capture,
                            CaptureHold::Quiesced(&checkpoint_waits),
                            deadline,
                            pass,
                        )
                        .await
                        .complete();
                    let shares = match shares {
                        Ok(shares) => shares,
                        Err(error) => {
                            if nervix_primitives::time::Instant::now() >= deadline {
                                return Err(error.change_context(progress.timeout()));
                            }
                            return Err(error);
                        }
                    };
                    progress.enter_within(CutPhase::ClosingCounters, deadline)?;
                    let after = self
                        .read_backup_quiesce_counters(domain, schedule.domain(domain))
                        .await?;
                    if self.inner.consensus.current_leader_tenure().as_ref()
                        != Some(&coordinator_tenure)
                    {
                        return Err(Report::new(BackupError::CoordinatorChanged {
                            domain: domain.clone(),
                        }));
                    }
                    progress.ensure_within(deadline)?;
                    progress.log_completed();
                    Ok::<_, Report<BackupError>>((capture, domain_captured_at, shares, after))
                })
            )
            .await
            .map_err(|_| checkpoint_waits.timeout(&progress));
            let resumed = self
                .resume_domain_after_alter(domain, Some(&mutation))
                .await
                .map_err(|error| {
                    error.change_context(BackupError::CaptureDomain {
                        domain: domain.clone(),
                        reason: "domain resume failed".to_string(),
                    })
                });
            let (capture, domain_captured_at, shares, after) =
                finish_backup_cut(&execution.reference, cut_result.flatten(), resumed)?;
            if self.inner.consensus.current_leader_tenure().as_ref() != Some(&coordinator_tenure) {
                return Err(Report::new(BackupError::CoordinatorChanged {
                    domain: domain.clone(),
                }));
            }
            Ok(CapturedDomain {
                capture,
                cut: BackupCut::Quiesced {
                    engaged_at,
                    released_at: current_timestamp(),
                    quiesce: BackupQuiesceCounters {
                        buffered_records: after.buffered_records,
                        buffered_bytes: after.buffered_bytes,
                        dropped_records: backup_counter_delta(
                            after.dropped_records,
                            before.dropped_records,
                            domain,
                        )?,
                        rejected_records: backup_counter_delta(
                            after.rejected_records,
                            before.rejected_records,
                            domain,
                        )?,
                    },
                },
                captured_at: domain_captured_at,
                shares,
            })
        }
        .await;
        let released = match self
            .inner
            .consensus
            .release_command_domain_mutation(
                execution.reference.clone(),
                owner,
                digest,
                domain.clone(),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(error) => Err(error.change_context(BackupError::CaptureDomain {
                domain: domain.clone(),
                reason: "mutation lease release failed".to_string(),
            })),
        };
        let captured = finish_backup_cut(&execution.reference, captured, released);
        if captured.is_ok()
            && self.inner.consensus.current_leader_tenure().as_ref() != Some(&coordinator_tenure)
        {
            return Err(Report::new(BackupError::CoordinatorChanged {
                domain: domain.clone(),
            }));
        }
        captured
    }

    async fn read_backup_quiesce_counters(
        &self,
        domain: &DomainName,
        scheduled: Option<&ScheduledDomain>,
    ) -> error_stack::Result<BackupQuiesceCounters, BackupError> {
        let mut totals = BackupQuiesceCounters::default();
        let Some(scheduled) = scheduled else {
            return Ok(totals);
        };
        for placed in scheduled.nodes() {
            if placed.node.kind() != ModelKind::Ingestor {
                continue;
            }
            let name = IngestorName::from(&placed.node.identifier);
            let ingestor = placed.cloned();
            for unit in ingestor.placement.units.keys() {
                let (summary, _) = self
                    .ingestor_summary(domain, &name, &ingestor, *unit)
                    .await
                    .map_err(|error| {
                        error.change_context(BackupError::CaptureDomain {
                            domain: domain.clone(),
                            reason: "ingestor inspection failed".to_string(),
                        })
                    })?;
                let counters = summary.quiesce_counters;
                let buffered_records = u64::try_from(counters.buffered_records).map_err(|_| {
                    Report::new(BackupError::QuiesceCounters {
                        domain: domain.clone(),
                    })
                })?;
                let buffered_bytes = u64::try_from(counters.buffered_bytes).map_err(|_| {
                    Report::new(BackupError::QuiesceCounters {
                        domain: domain.clone(),
                    })
                })?;
                add_backup_counter(&mut totals.buffered_records, buffered_records, domain)?;
                add_backup_counter(&mut totals.buffered_bytes, buffered_bytes, domain)?;
                add_backup_counter(&mut totals.dropped_records, counters.dropped_total, domain)?;
                add_backup_counter(
                    &mut totals.rejected_records,
                    counters.rejected_total,
                    domain,
                )?;
            }
        }

        Ok(totals)
    }

    /// The nodes a cut can reach: every node the cluster reports live, and this coordinator.
    pub(in crate::application) async fn cut_live_nodes(&self) -> BTreeSet<ClusterNodeName> {
        let mut live = BTreeSet::new();
        live.extend(self.inner.cluster.live_node_ids().await);
        live.insert(self.inner.consensus.local_node_id().clone());
        live
    }

    /// Refuses a quiesced cut, before it pauses anything, when it could not capture or drain all
    /// of the domain: the schedule places an entity whose state the archive captures on no node, or
    /// the cluster does not report live a scheduled state owner, whose state the archive would
    /// lack, or a node that runs the domain's work, whose admitted work the drain could not observe.
    async fn refuse_unreached_quiesced_cut(
        &self,
        domain: &DomainName,
        scheduled: Option<&ScheduledDomain>,
    ) -> error_stack::Result<(), BackupError> {
        let reach = CutReach::of(scheduled);
        if let Some(entity) = reach.unplaced_state() {
            return Err(Report::new(BackupError::state_unplaced(domain, entity)));
        }
        let live = self.cut_live_nodes().await;
        if let Some(unreached) = reach.unreached_state_owner(&live) {
            return Err(Report::new(BackupError::state_owner_unreachable(
                domain, unreached,
            )));
        }
        if let Some(unreached) = reach.unreached_executor(&live) {
            return Err(Report::new(BackupError::executor_unreachable(
                domain, unreached,
            )));
        }
        Ok(())
    }

    /// Makes every scheduled state owner stage its state, or only count it if that is what `pass` is
    /// for, at the revision `capture` read, or at a later one for a live cut, which holds no lease
    /// and checks afterwards whether the domain changed. Inventory arrives in the same publication
    /// round; transfer waits until after resume. A remote owner's capture shares the cut's budget,
    /// which ends at `deadline`, rather than a request deadline of its own: staging a domain's state
    /// takes as long as that state is large. A scheduled owner the cluster does not report live, or
    /// state the schedule places on no node, refuses the cut, because the archive would lack it.
    async fn capture_owner_state(
        &self,
        domain: &DomainName,
        capture: &ConfigurationCapture,
        hold: CaptureHold<'_>,
        deadline: nervix_primitives::time::Instant,
        pass: &mut CapturePass,
    ) -> OwnerCaptures {
        let reach = CutReach::of(capture.schedule.domain(domain));
        if let Some(entity) = reach.unplaced_state() {
            return OwnerCaptures::refused(Report::new(BackupError::state_unplaced(
                domain, entity,
            )));
        }
        let live = self.cut_live_nodes().await;
        if let Some(unreached) = reach.unreached_state_owner(&live) {
            return OwnerCaptures::refused(Report::new(BackupError::state_owner_unreachable(
                domain, unreached,
            )));
        }
        let owners: BTreeSet<ClusterNodeName> = reach.state_owners().cloned().collect();
        let revision = capture.applied.index;
        let quiesced = hold.is_quiesced();
        // Each of them keeps something for the pass from the moment it is asked.
        pass.reached.extend(owners.iter().cloned());
        let coordination = pass.coordination.clone();
        let purpose = pass.purpose;
        let results = futures_util::future::join_all(owners.iter().map(|node| {
            let coordination = coordination.clone();
            async move {
                let mut progress = CutProgress::at(
                    domain.clone(),
                    CaptureContext::Owner {
                        node: node.clone(),
                        coordination: coordination.clone(),
                    },
                    CutPhase::OwnerCapture,
                    nervix_primitives::time::Instant::now(),
                );
                let failed = |reason: &str| BackupError::CaptureDomain {
                    domain: domain.clone(),
                    reason: reason.to_string(),
                };
                let capture_request = CaptureDomainStateRequest {
                    coordination: coordination.clone(),
                    domain: domain.clone(),
                    revision,
                    quiesced,
                    purpose,
                };
                let answer = if node == self.inner.consensus.local_node_id() {
                    let answer = self
                        .handle_backup_capture_request(node, capture_request, |member| {
                            if let CaptureHold::Quiesced(waits) = hold {
                                waits.update(node, member.cloned());
                            }
                        })
                        .await;
                    if let CaptureHold::Quiesced(waits) = hold {
                        waits.update(node, None);
                    }
                    answer.change_context_lazy(|| failed("owner capture failed"))?
                } else if let CaptureHold::Quiesced(waits) = hold {
                    self.watch_backup_capture(node, capture_request, waits)
                        .await?
                } else {
                    self.inner
                        .interconnect
                        .request_by(
                            node,
                            capture_request,
                            nervix_interconnect::ExchangeDeadline::OperationCeiling(deadline),
                        )
                        .await
                        .change_context_lazy(|| failed("capture request failed"))?
                        .change_context_lazy(|| failed("owner capture failed"))?
                };
                if answer == DomainStateCapture::NoRoomNow {
                    progress.log_failed();
                    return Err(Report::new(BackupError::StagingRoomShort {
                        node: node.clone(),
                    }));
                }
                progress.enter_within(CutPhase::OwnerInventory, deadline)?;
                let inventory_request = CaptureInventoryRequest {
                    coordination,
                    domain: domain.clone(),
                };
                let inventory = if node == self.inner.consensus.local_node_id() {
                    self.handle_backup_inventory_request(node, inventory_request)
                        .await
                } else {
                    self.inner
                        .interconnect
                        .request_by(
                            node,
                            inventory_request,
                            nervix_interconnect::ExchangeDeadline::OperationCeiling(deadline),
                        )
                        .await
                        .change_context_lazy(|| failed("inventory request failed"))?
                };
                let sections =
                    inventory.change_context_lazy(|| failed("owner inventory failed"))?;
                progress.ensure_within(deadline)?;
                progress.log_completed();
                Ok::<_, Report<BackupError>>(OwnerShare {
                    node: node.clone(),
                    domain: domain.clone(),
                    answer,
                    sections,
                })
            }
        }))
        .await;
        let mut captures = OwnerCaptures {
            asked: owners,
            ..OwnerCaptures::default()
        };
        for result in results {
            match result {
                Ok(share) => captures.shares.push(share),
                Err(failure) => {
                    if captures.failure.is_none() {
                        captures.failure = Some(failure);
                    }
                }
            }
        }
        captures
    }

    /// Brings every section of `shares` within this node's reach, share by share, until one fails.
    /// What this node captured stays where it is, and what another node captured is received into
    /// `archive_volume`, which later holds the archive's frame as well.
    async fn gather_captured_sections(
        &self,
        shares: &[OwnerShare],
        pass: &CapturePass,
        archive_volume: &mut StagedVolumeWriter,
    ) -> error_stack::Result<Vec<MeasuredSection>, BackupError> {
        let mut sections = Vec::new();
        for share in shares {
            nervix_primitives::task::consume_budget().await;
            if share.sections.is_empty() {
                continue;
            }
            let gathered = if &share.node == self.inner.consensus.local_node_id() {
                self.own_captured_sections(share, pass)?
            } else {
                self.receive_captured_sections(share, pass, archive_volume)
                    .await?
            };
            sections.extend(gathered);
        }
        Ok(sections)
    }

    /// The sections this node captured itself, in the file it captured them into.
    fn own_captured_sections(
        &self,
        share: &OwnerShare,
        pass: &CapturePass,
    ) -> error_stack::Result<Vec<MeasuredSection>, BackupError> {
        let mut sections = Vec::with_capacity(share.sections.len());
        for section in &share.sections {
            let request = FetchCapturedSection {
                coordination: pass.coordination.clone(),
                domain: share.domain.clone(),
                path: section.path.clone(),
            };
            let Some(placed) = self.captured_backup_section(&share.node, &request) else {
                return Err(share.failed("locally captured section is unavailable"));
            };
            if placed.part.length != section.length || placed.part.digest != section.digest {
                return Err(share.failed("locally captured section differs from its inventory"));
            }
            sections.push(MeasuredSection {
                entry: captured_entry(&share.domain, section)?,
                domain: Some(share.domain.clone()),
                source: SectionSource::Captured(placed),
            });
        }
        Ok(sections)
    }

    /// Receives the sections another node captured over the interconnect, one stream after another,
    /// into `volume`, and verifies each before it becomes part of the archive.
    async fn receive_captured_sections(
        &self,
        share: &OwnerShare,
        pass: &CapturePass,
        volume: &mut StagedVolumeWriter,
    ) -> error_stack::Result<Vec<MeasuredSection>, BackupError> {
        let failure = || captured_section_failure(&share.domain);
        let mut length = 0_u64;
        for section in &share.sections {
            length = length
                .checked_add(section.length)
                .ok_or_else(|| share.failed("captured sections exceed the address space"))?;
        }
        // The room of the whole share comes before its first stream. Files that borrowed it may
        // need a stream of their own to end.
        volume
            .make_room(length)
            .await
            .map_err(|error| self.staging_failure(error, failure()))?;
        let mut parts = Vec::with_capacity(share.sections.len());
        for section in &share.sections {
            nervix_primitives::task::consume_budget().await;
            // The cut has ended. Its immutable section waits for the bulk connection's shared stream and
            // admission as long as its owner lives, independently of replica snapshot traffic.
            let mut body = self
                .inner
                .interconnect
                .request_stream(
                    &share.node,
                    FetchCapturedSection {
                        coordination: pass.coordination.clone(),
                        domain: share.domain.clone(),
                        path: section.path.clone(),
                    },
                )
                .await
                .change_context_lazy(failure)?;
            if body.content_length() != section.length {
                return Err(share.failed("captured section length differs from its inventory"));
            }
            while let Some(chunk) = body.next_received().await.change_context_lazy(failure)? {
                nervix_primitives::task::consume_budget().await;
                volume.extend(chunk).await.change_context_lazy(failure)?;
            }
            drop(body);
            let part = volume.close_part();
            if part.length != section.length || part.digest != section.digest {
                return Err(share.failed("captured section digest differs from its inventory"));
            }
            parts.push(part);
        }
        let mut sections = Vec::with_capacity(parts.len());
        for (section, part) in share.sections.iter().zip(parts) {
            sections.push(MeasuredSection {
                entry: captured_entry(&share.domain, section)?,
                domain: Some(share.domain.clone()),
                source: SectionSource::Received(part),
            });
        }
        Ok(sections)
    }

    /// The instant the backup's archive stops being downloadable: when the retry validity of its
    /// execution reference ends, which is also when its outcome stops being recoverable.
    fn backup_retained_until(
        &self,
        execution: &CommandExecution,
    ) -> error_stack::Result<Timestamp, BackupError> {
        let issued_at = execution
            .reference
            .retry_issued_at()
            .change_context(BackupError::RetryWindow)?;
        issued_at
            .checked_add(self.command_execution_policy().retry_validity())
            .change_context(BackupError::RetryWindow)
    }

    /// Measures every planned section: the length and BLAKE3 digest its manifest entry declares.
    /// A resource version's archive is read once here and once more when it is written, and must
    /// be identical both times.
    async fn measure_sections(
        &self,
        planned: Vec<PlannedSection>,
    ) -> error_stack::Result<Vec<MeasuredSection>, BackupError> {
        let mut measured = Vec::with_capacity(planned.len());
        for section in planned {
            nervix_primitives::task::consume_budget().await;
            let PlannedSection {
                path,
                domain,
                content,
            } = section;
            let measured_section = match content {
                PlannedContent::Held { content, bytes } => MeasuredSection {
                    entry: SectionEntry {
                        path,
                        content,
                        length: bytes.len().arch_into(),
                        digest: SectionDigester::digest_of(&bytes),
                    },
                    domain,
                    source: SectionSource::Held(bytes),
                },
                PlannedContent::ResourceArchive { id, archive_bytes } => {
                    let digester = self.digest_resource_archive(&id).await?;
                    if digester.length() != archive_bytes {
                        return Err(resource_mismatch(&id));
                    }
                    MeasuredSection {
                        entry: SectionEntry {
                            path,
                            content: SectionContent::ResourceArchive,
                            length: digester.length(),
                            digest: digester.finish(),
                        },
                        domain,
                        source: SectionSource::ResourceArchive(id),
                    }
                }
            };
            measured.push(measured_section);
        }
        Ok(measured)
    }

    /// Reads a resource version's original archive through, measuring it.
    async fn digest_resource_archive(
        &self,
        id: &ResourceId,
    ) -> error_stack::Result<SectionDigester, BackupError> {
        let mut reader = self
            .inner
            .resource_store
            .open_archive(id)
            .await
            .change_context_lazy(|| resource_unavailable_error(id))?;
        let mut digester = SectionDigester::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let chunk = reader
                .next_chunk()
                .await
                .change_context_lazy(|| resource_unavailable_error(id))?;
            let Some(chunk) = chunk else {
                break;
            };
            digester.update(chunk.as_ref());
        }
        Ok(digester)
    }

    /// Puts the archive `layout` describes together in this node's staging area. Sections this
    /// node captured stay in their own files; sections received from other nodes already lie in
    /// `frame`, and everything between them is written behind them in the same file.
    async fn stage_archive(
        &self,
        layout: &ArchiveLayout,
        sections: &[MeasuredSection],
        mut frame: StagedVolumeWriter,
    ) -> error_stack::Result<StagedAssembly, BackupError> {
        let mut sources = BTreeMap::new();
        let mut frame_bytes = layout.total_bytes();
        for section in sections {
            sources.insert(&section.entry.path, &section.source);
            if matches!(
                section.source,
                SectionSource::Captured(_) | SectionSource::Received(_)
            ) {
                frame_bytes = frame_bytes
                    .checked_sub(section.entry.length)
                    .verified("the layout counted every section it was built from");
            }
        }
        frame
            .make_room(frame_bytes)
            .await
            .map_err(|error| self.staging_failure(error, BackupError::Staging))?;
        let executor = self.inner.runtime.executor().clone();
        let mut connector = StagingEmitter::new(StagedAssemblyBuilder::around(frame), executor);
        for piece in layout.pieces() {
            nervix_primitives::task::consume_budget().await;
            match piece {
                ArchivePiece::Bytes(bytes) => connector.write(bytes).await?,
                ArchivePiece::Section(entry) => {
                    let Some(source) = sources.get(&entry.path) else {
                        return Err(Report::new(BackupError::Encoding));
                    };
                    match source {
                        SectionSource::Held(bytes) => connector.write(bytes).await?,
                        SectionSource::ResourceArchive(id) => {
                            self.copy_resource_archive(id, entry, &mut connector)
                                .await?;
                        }
                        SectionSource::Captured(section) => connector.place(section).await?,
                        SectionSource::Received(part) => connector.place_frame(*part).await?,
                    }
                }
            }
        }
        let archive = connector.finish().await?;
        if archive.length() != layout.total_bytes() {
            return Err(Report::new(BackupError::Encoding));
        }
        Ok(archive)
    }

    /// Copies a resource version's original archive into the staged archive, refusing it if it
    /// changed since it was measured.
    async fn copy_resource_archive(
        &self,
        id: &ResourceId,
        entry: &SectionEntry,
        connector: &mut StagingEmitter,
    ) -> error_stack::Result<(), BackupError> {
        let mut reader = self
            .inner
            .resource_store
            .open_archive(id)
            .await
            .change_context_lazy(|| resource_unavailable_error(id))?;
        let mut digester = SectionDigester::new();
        connector.flush().await?;
        loop {
            nervix_primitives::task::consume_budget().await;
            let chunk = reader
                .next_chunk()
                .await
                .change_context_lazy(|| resource_unavailable_error(id))?;
            let Some(chunk) = chunk else {
                break;
            };
            digester.update(chunk.as_ref());
            if digester.length() > entry.length {
                return Err(resource_mismatch(id));
            }
            connector.write_charged(chunk).await?;
        }
        if digester.length() != entry.length || digester.finish() != entry.digest {
            return Err(resource_mismatch(id));
        }
        Ok(())
    }
}

impl OwnerShare {
    fn failed(&self, reason: &str) -> Report<BackupError> {
        Report::new(BackupError::CaptureDomain {
            domain: self.domain.clone(),
            reason: reason.to_string(),
        })
    }
}

/// Why a section its owner captured did not become part of the archive.
fn captured_section_failure(domain: &DomainName) -> BackupError {
    BackupError::CaptureDomain {
        domain: domain.clone(),
        reason: "captured state section could not be read or staged".to_string(),
    }
}

/// The archive's entry for a section its owner captured of `domain`.
fn captured_entry(
    domain: &DomainName,
    section: &CapturedSectionInventory,
) -> error_stack::Result<SectionEntry, BackupError> {
    let path = SectionPath::parse(&section.path)
        .change_context_lazy(|| captured_section_failure(domain))?;
    Ok(SectionEntry {
        path,
        content: interconnect::section_content(section.kind),
        length: section.length,
        digest: SectionDigest::from_bytes(section.digest),
    })
}

/// What the archive says about where it took `domain` from.
fn domain_capture(
    capture: &ConfigurationCapture,
    domain: &DomainName,
    cut: BackupCut,
) -> error_stack::Result<DomainCapture, BackupError> {
    let Some(parameters) = capture.parameters.as_ref() else {
        return Err(Report::new(BackupError::ClusterParametersUnseeded));
    };
    Ok(DomainCapture {
        entity_label_policy: nervix_models::EntityLabelPolicy::from(parameters),
        domain: domain.clone(),
        revision: capture.applied.index,
        raft_log: RaftLogPosition {
            term: capture.applied.term,
            index: capture.applied.index,
        },
        cut,
    })
}

enum BackupFailureKind<'a> {
    Definitive,
    /// A staging area had no room for the attempt, and the backup starts over.
    ShortOfRoom,
    LeadershipLost(&'a LeadershipObservation),
    CoordinatorChanged,
}

fn backup_failure_kind(report: &Report<BackupError>) -> BackupFailureKind<'_> {
    // A confirmed pause's application or drain already failed before an abandoned pause's
    // resume failed. The cleanup's authority loss does not replace that definitive failure.
    if matches!(report.current_context(), BackupError::CaptureTimeout { .. })
        || matches!(
            report.downcast_ref::<DomainAlterError>(),
            Some(DomainAlterError::ResumeAfterAbandonedAlter { .. })
        )
    {
        return BackupFailureKind::Definitive;
    }
    if let BackupError::StagingRoomShort { .. } = report.current_context() {
        return BackupFailureKind::ShortOfRoom;
    }
    if let Some(ConsensusError::LeadershipLost { observed }) =
        report.downcast_ref::<ConsensusError>()
    {
        return BackupFailureKind::LeadershipLost(observed);
    }
    if matches!(
        report.current_context(),
        BackupError::CoordinatorChanged { .. } | BackupError::TenureLostBeforeCapture
    ) {
        return BackupFailureKind::CoordinatorChanged;
    }
    BackupFailureKind::Definitive
}

/// A definitive cut failure takes precedence over cleanup. An uncertain cut yields to cleanup, and
/// so does one that fell short of staging room: the backup starts over only once its domain runs
/// again.
fn finish_backup_cut<T>(
    reference: &CommandExecutionReference,
    captured: error_stack::Result<T, BackupError>,
    cleanup: error_stack::Result<(), BackupError>,
) -> error_stack::Result<T, BackupError> {
    match (captured, cleanup) {
        (Ok(captured), Ok(())) => Ok(captured),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(captured), Err(cleanup)) => {
            tracing::warn!(
                execution = %reference,
                cut_error = %format_args!("{captured:#}"),
                cleanup_error = %format_args!("{cleanup:#}"),
                "backup cut and cleanup both failed"
            );
            if matches!(
                backup_failure_kind(&captured),
                BackupFailureKind::Definitive
            ) {
                Err(captured)
            } else {
                Err(cleanup)
            }
        }
    }
}

/// Resolves what a backup covers against the capture: every domain for the cluster, or the one
/// domain named, or the one the session had selected when the backup was admitted.
fn resolve_scope(
    scope: &BackupScope,
    execution: &CommandExecution,
    capture: &ConfigurationCapture,
) -> error_stack::Result<PlannedScope, BackupError> {
    let domain = match scope {
        BackupScope::Cluster => {
            return Ok(PlannedScope {
                scope: ArchiveScope::Cluster,
                domains: capture.domains.keys().cloned().collect(),
            });
        }
        BackupScope::Domain(Some(domain)) => domain.clone(),
        BackupScope::Domain(None) => match execution.domain() {
            Some(domain) => domain.clone(),
            None => return Err(Report::new(BackupError::NoActiveDomain)),
        },
    };
    if !capture.domains.contains_key(&domain) {
        return Err(Report::new(BackupError::DomainNotFound { domain }));
    }
    Ok(PlannedScope {
        scope: ArchiveScope::Domain(domain.clone()),
        domains: vec![domain],
    })
}

fn users_count(scope: &PlannedScope, capture: &ConfigurationCapture) -> Option<u64> {
    if !scope.with_users() {
        return None;
    }
    Some(capture.users.len().arch_into())
}

/// The sections and bytes the archive holds for each domain, in name order.
fn domain_summaries(
    captures: &[DomainCapture],
    sections: &[MeasuredSection],
) -> Vec<BackupDomainSummary> {
    let mut totals: BTreeMap<&DomainName, DomainTotals> = BTreeMap::new();
    for capture in captures {
        totals.insert(&capture.domain, DomainTotals::default());
    }
    for section in sections {
        let Some(domain) = &section.domain else {
            continue;
        };
        if let Some(total) = totals.get_mut(domain) {
            total.add(section.entry.length);
        }
    }
    let mut summaries = Vec::with_capacity(totals.len());
    for (domain, total) in totals {
        let capture = captures
            .iter()
            .find(|capture| &capture.domain == domain)
            .assured("every total was initialized from a domain capture");
        summaries.push(BackupDomainSummary {
            domain: domain.clone(),
            revision: capture.revision,
            cut: capture.cut,
            sections: total.sections,
            section_bytes: total.bytes,
        });
    }
    summaries
}

/// The sections and bytes counted for one domain so far.
#[derive(Default)]
struct DomainTotals {
    sections: u64,
    bytes: u64,
}

impl DomainTotals {
    fn add(&mut self, length: u64) {
        self.sections = self
            .sections
            .checked_add(1)
            .assured("a domain has fewer sections than the address space can hold");
        self.bytes = self
            .bytes
            .checked_add(length)
            .verified("the layout already summed every section of the archive within 64 bits");
    }
}

/// The message a completed backup reports.
fn backup_message(backup: &Backup, summary: &BackupArchiveSummary) -> String {
    let scope = match &backup.scope {
        BackupScope::Cluster => "the cluster".to_string(),
        BackupScope::Domain(_) => match summary.domains.first() {
            Some(domain) => format!("domain '{}'", domain.domain),
            None => "no domain".to_string(),
        },
    };
    let users = match summary.users {
        Some(users) => format!(", {users} users"),
        None => String::new(),
    };
    let resources = match summary.resources {
        BackupResources::Included => "",
        BackupResources::Omitted => " without resource bytes",
    };
    format!(
        "backed up {scope}: {} domains{users}, {} bytes{resources}, digest {}",
        summary.domains.len(),
        summary.total_bytes,
        summary.digest,
    )
}

/// The version a planned resource archive names. Planning counts versions from one.
fn planned_version(id: &ResourceId) -> NonZeroU64 {
    NonZeroU64::new(id.version).verified("planning numbers resource versions from one")
}

fn resource_unavailable_error(id: &ResourceId) -> BackupError {
    BackupError::ResourceUnavailable {
        domain: id.domain.clone(),
        resource: id.identifier.clone(),
        version: planned_version(id),
    }
}

fn resource_mismatch(id: &ResourceId) -> Report<BackupError> {
    Report::new(BackupError::ResourceMismatch {
        domain: id.domain.clone(),
        resource: id.identifier.clone(),
        version: planned_version(id),
    })
}

fn add_backup_counter(
    total: &mut u64,
    value: u64,
    domain: &DomainName,
) -> error_stack::Result<(), BackupError> {
    *total = total.checked_add(value).ok_or_else(|| {
        Report::new(BackupError::QuiesceCounters {
            domain: domain.clone(),
        })
    })?;
    Ok(())
}

fn backup_counter_delta(
    after: u64,
    before: u64,
    domain: &DomainName,
) -> error_stack::Result<u64, BackupError> {
    after.checked_sub(before).ok_or_else(|| {
        Report::new(BackupError::QuiesceCounters {
            domain: domain.clone(),
        })
    })
}

/// Puts an archive together, writing the bytes between its captured sections in chunks of the
/// executor's bulk size, however small the pieces it is handed.
struct StagingEmitter {
    archive: StagedAssemblyBuilder,
    executor: Executor,
    buffer: Option<BudgetedBuffer>,
    chunk_bytes: usize,
}

impl StagingEmitter {
    fn new(archive: StagedAssemblyBuilder, executor: Executor) -> Self {
        let chunk = executor
            .limits()
            .bulk_chunk_bytes
            .as_u64()
            .min(executor.data_limits().data.as_u64());
        let chunk_bytes = chunk.arch_into();
        Self {
            archive,
            executor,
            buffer: None,
            chunk_bytes,
        }
    }

    async fn write(&mut self, mut bytes: &[u8]) -> error_stack::Result<(), BackupError> {
        while !bytes.is_empty() {
            nervix_primitives::task::consume_budget().await;
            if self.buffer.is_none() {
                let limit: u64 = self.chunk_bytes.arch_into();
                let charge = self
                    .executor
                    .reserve(DataKind::Source, limit)
                    .await
                    .change_context(BackupError::Staging)?;
                self.buffer = Some(BudgetedBuffer::with_limit(charge, limit));
            }
            let buffer = self.buffer.as_mut().assured("the frame buffer is admitted");
            let room = self
                .chunk_bytes
                .checked_sub(buffer.len())
                .verified("a full buffer is flushed");
            let taken = room.min(bytes.len());
            buffer
                .try_extend_from_slice(&bytes[..taken])
                .change_context(BackupError::Staging)?;
            bytes = &bytes[taken..];
            if buffer.len() == self.chunk_bytes {
                self.flush().await?;
            }
        }
        Ok(())
    }

    /// Writes an already charged chunk. The resource reader takes each chunk after the
    /// frame buffer has been flushed.
    async fn write_charged(&mut self, chunk: ChargedBytes) -> error_stack::Result<(), BackupError> {
        self.flush().await?;
        self.archive
            .write(chunk)
            .await
            .change_context(BackupError::Staging)
    }

    /// Puts a captured section behind what is buffered, from the file it already lies in.
    async fn place(&mut self, section: &PlacedSection) -> error_stack::Result<(), BackupError> {
        self.flush().await?;
        self.archive
            .place(section.volume.clone(), section.part)
            .change_context(BackupError::Staging)
    }

    /// Puts a received section behind what is buffered, from the archive's own file it was
    /// received into.
    async fn place_frame(&mut self, part: VolumePart) -> error_stack::Result<(), BackupError> {
        self.flush().await?;
        self.archive
            .place_frame(part)
            .change_context(BackupError::Staging)
    }

    /// Writes the framed portion that fits in one bounded chunk.
    async fn flush(&mut self) -> error_stack::Result<(), BackupError> {
        let Some(buffer) = self.buffer.take() else {
            return Ok(());
        };
        self.archive
            .write(ChargedBytes::from_buffer(buffer))
            .await
            .change_context(BackupError::Staging)
    }

    /// Completes the archive, once it was read back as it was written.
    async fn finish(mut self) -> error_stack::Result<StagedAssembly, BackupError> {
        self.flush().await?;
        self.archive
            .finish(&self.executor)
            .await
            .change_context(BackupError::Staging)
    }
}
