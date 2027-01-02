//! Typed node-to-node operations for capturing and installing backup state.
//!
//! Layer: control plane.
//! - **Owns.** Backup drain, staging room, capture and inventory handlers, the bulk section fetch,
//!   and the restore state-install handlers, all bound to a coordinator process identity.
//! - **Depends on.** The authenticated interconnect contract, shutdown's admitted-work view, what
//!   the node keeps for a coordination, and typed state placements.
//! - **Must not know.** Archive encoding, database keys, or the client's backup destination.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeSet;

use error_stack::{FrameKind, Report, ResultExt as _};
use futures_util::stream;
use meticulous::OptionExt as _;
use nervix_backup::{RecordKind, SectionContent, SectionPath};
use nervix_execution::{DataKind, Executor};
use nervix_interconnect::{
    DuplexResponses, HandlerRegistrationError, RemoteOperationFailure, RemoteOperationSubject,
    StreamHandlerError, StreamingResponse, Transport,
    backup::{BackupCaptureUpdate, WatchBackupCapture},
};
use nervix_models::{
    ClusterNodeName, DomainName, DomainStatus, ModelKind, NodeUnitRef, RestoreStateAuthority,
    ScheduledDomain,
};
use nervix_primitives::{
    sync::{Arc, watch},
    time::Instant,
};

use super::{
    BackupError,
    captured_sections::{CapturedShare, PlacedSection, SectionCapture},
    cut_progress::{CaptureContext, CheckpointWaits, CutPhase, CutProgress},
};
use crate::{
    application::session_service::SessionServiceImpl,
    runtime::{
        CapturedDomainState, CapturedMaterializedState, RestoredRuntimeState,
        RestoredUploadIdentity, SnapshotStaging, SnapshotStagingError, StagedAssemblyReader,
        StagedVolumeWriter, StagingClaim, StagingNeed,
    },
};

/// The cut's progress, which every attempt of the capture records its phases in.
pub(super) type SharedProgress<'p> = nervix_primitives::sync::blocking::Mutex<&'p mut CutProgress>;

/// One node's share of a cut: the domain, whether it is quiesced, its status, and the entities
/// the cut's schedule names this node the primary of.
#[derive(Clone, Copy)]
pub(super) struct LocalCut<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) quiesced: bool,
    pub(super) status: &'a DomainStatus,
    pub(super) primaries: &'a ahash::HashSet<NodeUnitRef>,
}

/// What every attempt of one capture cuts and stages again.
#[derive(Clone, Copy)]
struct CaptureAttempt<'a, 'p> {
    request: &'a CaptureDomainStateRequest,
    status: &'a DomainStatus,
    primaries: &'a ahash::HashSet<NodeUnitRef>,
    scheduled: Option<&'a ScheduledDomain>,
    space: &'a CaptureSpace,
    progress: &'a SharedProgress<'p>,
}

/// Where a capture writes the sections of its share.
enum CaptureSpace {
    /// Into the room this node promised its coordinator beforehand.
    Promised(Arc<StagingClaim>),
    /// Into what the staging area has free at the moment.
    Free,
    /// Nowhere: the coordinator only learns how much room they take.
    Counted,
}

impl CaptureSpace {
    /// The empty volume one attempt of the capture writes into.
    fn volume(&self, staging: &SnapshotStaging) -> StagedVolumeWriter {
        match self {
            Self::Promised(claim) => staging.volume_in(claim.clone()),
            Self::Free => staging.volume(),
            Self::Counted => staging.count_volume(),
        }
    }
}

use nervix_interconnect::backup::CapturedStateSectionKind;
pub(in crate::application) use nervix_interconnect::backup::{
    CaptureDomainStateRequest, CaptureInventoryRequest, CapturePurpose, CapturedSectionInventory,
    DomainStateCapture, FetchCapturedSection, InstallRestoredStateAction,
    InstallRestoredStateRequest, ReleaseCapturedSections, ReleasedCapture, ReserveCaptureRoom,
    RestoreStateInventory, StagingRoomRefusal,
};

pub(super) fn section_kind(content: SectionContent) -> Option<CapturedStateSectionKind> {
    match content {
        SectionContent::Record(RecordKind::InferencerStateDescriptor) => {
            Some(CapturedStateSectionKind::InferencerDescriptor)
        }
        SectionContent::InferencerTensorValues => {
            Some(CapturedStateSectionKind::InferencerTensorValues)
        }
        SectionContent::Record(RecordKind::WasmStateDescriptor) => {
            Some(CapturedStateSectionKind::WasmDescriptor)
        }
        SectionContent::Record(RecordKind::KafkaOffsets) => {
            Some(CapturedStateSectionKind::KafkaOffsets)
        }
        SectionContent::Record(RecordKind::BranchLifecycle) => {
            Some(CapturedStateSectionKind::BranchLifecycle)
        }
        SectionContent::WasmGuestBlob => Some(CapturedStateSectionKind::WasmGuestBlob),
        SectionContent::Record(RecordKind::MaterializedRelayDescriptor) => {
            Some(CapturedStateSectionKind::MaterializedDescriptor)
        }
        SectionContent::Record(RecordKind::MaterializedIdentities) => {
            Some(CapturedStateSectionKind::MaterializedIdentities)
        }
        SectionContent::MaterializedColumns => Some(CapturedStateSectionKind::MaterializedColumns),
        SectionContent::Record(RecordKind::DeduplicatorStateDescriptor) => {
            Some(CapturedStateSectionKind::DeduplicatorDescriptor)
        }
        SectionContent::DeduplicatorKeys => Some(CapturedStateSectionKind::DeduplicatorKeys),
        SectionContent::Record(RecordKind::WindowStateDescriptor) => {
            Some(CapturedStateSectionKind::WindowDescriptor)
        }
        SectionContent::WindowInputRows => Some(CapturedStateSectionKind::WindowInputRows),
        SectionContent::WindowArgumentColumns => {
            Some(CapturedStateSectionKind::WindowArgumentColumns)
        }
        _ => None,
    }
}

pub(super) fn section_content(kind: CapturedStateSectionKind) -> SectionContent {
    match kind {
        CapturedStateSectionKind::InferencerDescriptor => {
            SectionContent::Record(RecordKind::InferencerStateDescriptor)
        }
        CapturedStateSectionKind::InferencerTensorValues => SectionContent::InferencerTensorValues,
        CapturedStateSectionKind::WasmDescriptor => {
            SectionContent::Record(RecordKind::WasmStateDescriptor)
        }
        CapturedStateSectionKind::KafkaOffsets => SectionContent::Record(RecordKind::KafkaOffsets),
        CapturedStateSectionKind::BranchLifecycle => {
            SectionContent::Record(RecordKind::BranchLifecycle)
        }
        CapturedStateSectionKind::WasmGuestBlob => SectionContent::WasmGuestBlob,
        CapturedStateSectionKind::MaterializedDescriptor => {
            SectionContent::Record(RecordKind::MaterializedRelayDescriptor)
        }
        CapturedStateSectionKind::MaterializedIdentities => {
            SectionContent::Record(RecordKind::MaterializedIdentities)
        }
        CapturedStateSectionKind::MaterializedColumns => SectionContent::MaterializedColumns,
        CapturedStateSectionKind::DeduplicatorDescriptor => {
            SectionContent::Record(RecordKind::DeduplicatorStateDescriptor)
        }
        CapturedStateSectionKind::DeduplicatorKeys => SectionContent::DeduplicatorKeys,
        CapturedStateSectionKind::WindowDescriptor => {
            SectionContent::Record(RecordKind::WindowStateDescriptor)
        }
        CapturedStateSectionKind::WindowInputRows => SectionContent::WindowInputRows,
        CapturedStateSectionKind::WindowArgumentColumns => SectionContent::WindowArgumentColumns,
    }
}

impl SessionServiceImpl {
    /// Receives a paused owner's active unit and final answer under the coordinator's cut ceiling.
    pub(super) async fn watch_backup_capture(
        &self,
        owner: &ClusterNodeName,
        request: CaptureDomainStateRequest,
        waits: &CheckpointWaits,
    ) -> error_stack::Result<DomainStateCapture, BackupError> {
        let domain = request.domain.clone();
        let failed = |reason: &str| BackupError::CaptureDomain {
            domain: domain.clone(),
            reason: reason.to_string(),
        };
        let answer = async {
            let mut frames = self
                .inner
                .interconnect
                .request_response_frames(owner, WatchBackupCapture(request))
                .await
                .change_context_lazy(|| failed("capture request failed"))?;
            loop {
                nervix_primitives::task::consume_budget().await;
                match frames
                    .next()
                    .await
                    .change_context_lazy(|| failed("capture reply failed"))?
                {
                    Some(BackupCaptureUpdate::Checkpointing(member)) => waits.update(owner, member),
                    Some(BackupCaptureUpdate::Answered(answer)) => {
                        return answer.change_context_lazy(|| failed("owner capture failed"));
                    }
                    None => return Err(Report::new(failed("capture ended without an answer"))),
                }
            }
        }
        .await;
        // A finished or refused exchange is no longer waiting for a unit. If the whole cut
        // expires while this future is pending, the coordinator still has the last update.
        waits.update(owner, None);
        answer
    }

    pub(crate) fn register_backup_state_handlers(
        &self,
        interconnect: &Transport,
    ) -> Result<(), Report<HandlerRegistrationError>> {
        let room = self.clone();
        interconnect.register_handler::<ReserveCaptureRoom, _, _>(move |context, request| {
            let service = room.clone();
            let peer = context.peer_node_id().clone();
            async move { service.handle_capture_room_request(&peer, request).await }
        })?;
        let capture = self.clone();
        interconnect.register_handler::<CaptureDomainStateRequest, _, _>(
            move |context, request| {
                let service = capture.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    service
                        .handle_backup_capture_request(&peer, request, |_| {})
                        .await
                }
            },
        )?;
        let watched = self.clone();
        interconnect.register_duplex_handler::<WatchBackupCapture, _, _>(
            move |context, WatchBackupCapture(request), _items| {
                let service = watched.clone();
                async move {
                    if !request.quiesced || !context.authenticates(&request.coordination) {
                        return Err(Report::new(StreamHandlerError::new(
                            "the paused capture does not belong to the authenticated coordinator",
                        )));
                    }
                    let peer = context.peer_node_id().clone();
                    let (checkpointing, changes) = watch::channel(None);
                    let capture = Box::pin(async move {
                        service
                            .handle_backup_capture_request(&peer, request, |member| {
                                checkpointing.send_replace(member.cloned());
                            })
                            .await
                    });
                    Ok(DuplexResponses::new(stream::unfold(
                        Some((capture, changes)),
                        |state| async move {
                            let (mut capture, mut changes) = state?;
                            // The capture publishes without waiting for the coordinator to read
                            // each update. The latest unit is enough to diagnose an expired cut.
                            let frame = nervix_primitives::select! {
                                biased;
                                answer = &mut capture => {
                                    return Some((Ok(BackupCaptureUpdate::Answered(answer)), None));
                                }
                                changed = changes.changed() => {
                                    changed.ok()?;
                                    BackupCaptureUpdate::Checkpointing(
                                        changes.borrow_and_update().clone(),
                                    )
                                }
                            };
                            Some((Ok(frame), Some((capture, changes))))
                        },
                    )))
                }
            },
        )?;
        let inventory = self.clone();
        interconnect.register_handler::<CaptureInventoryRequest, _, _>(
            move |context, request| {
                let service = inventory.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    service
                        .handle_backup_inventory_request(&peer, request)
                        .await
                }
            },
        )?;
        let release = self.clone();
        interconnect.register_handler::<ReleaseCapturedSections, _, _>(
            move |context, request| {
                let service = release.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    // Only the coordinator that staged the sections releases them.
                    if request.coordination.coordinator() == &peer {
                        service.release_staged_backup_sections(request);
                    }
                }
            },
        )?;
        let fetch = self.clone();
        interconnect.register_stream_handler::<FetchCapturedSection, _, _>(
            move |context, request| {
                let service = fetch.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    if service.inner.consensus.current_leader().await.as_ref() != Some(&peer) {
                        return Err(Report::new(StreamHandlerError::new(
                            "capture coordinator is not the current leader",
                        )));
                    }
                    #[cfg(feature = "testing")]
                    service
                        .inner
                        .runtime
                        .pause_backup_cut_if_armed(
                            &request.domain,
                            crate::fault_injection::BackupCutBoundary::SectionOpening,
                        )
                        .await;
                    let section = service
                        .captured_backup_section(&peer, &request)
                        .ok_or_else(|| {
                            StreamHandlerError::new("captured state section is unavailable")
                        })?;
                    let length = section.part.length;
                    let executor = service.inner.runtime.executor();
                    let chunk_bytes = executor.limits().bulk_chunk_bytes.as_u64();
                    // The reader keeps the share's file until the coordinator took the section, even
                    // when the coordinator releases the share meanwhile.
                    let reader = StagedAssemblyReader::of_part(
                        section.volume,
                        section.part,
                        executor,
                        DataKind::Transfer,
                    );
                    let chunks = stream::unfold(Some(reader), move |state| async move {
                        let mut reader = state?;
                        match reader.next_chunk(chunk_bytes).await {
                            Ok(Some(chunk)) => Some((Ok(chunk), Some(reader))),
                            Ok(None) => None,
                            Err(error) => Some((Err(StreamHandlerError::with_cause(error)), None)),
                        }
                    });
                    Ok(StreamingResponse::new(length, chunks))
                }
            },
        )?;
        let install = self.clone();
        interconnect.register_handler::<InstallRestoredStateRequest, _, _>(
            move |context, request| {
                let service = install.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    service
                        .handle_restore_state_install_request(&peer, request)
                        .await
                }
            },
        )
    }

    /// Captures this node's share of a cut: the state of `primaries`, the entities the cut's
    /// schedule names this node the primary of, charging everything the cut holds through
    /// `executor`, which draws from the capture's allowances.
    pub(super) async fn capture_local_state(
        &self,
        executor: &Executor,
        cut: LocalCut<'_>,
        progress: &SharedProgress<'_>,
    ) -> Result<CapturedDomainState, Report<RemoteOperationFailure>> {
        let LocalCut {
            domain,
            quiesced,
            status,
            primaries,
        } = cut;
        let runtime = self.inner.runtime.clone();
        progress.lock().enter(CutPhase::StorageCapture);
        let domain_owned = domain.clone();
        let status = status.clone();
        let primaries = primaries.clone();
        let cut_executor = executor.clone();
        // The cut's job allocates nothing its token could be charged for: what the cut holds is
        // charged through the capture's shares.
        let reservation = executor.charge_nothing(DataKind::Quiesce);
        let read = executor
            .run_blocking(reservation, move |_charge, cancellation| {
                runtime.capture_backup_state(
                    &cut_executor,
                    crate::runtime::BackupCut {
                        domain: &domain_owned,
                        quiesced,
                        status: &status,
                        primaries: &primaries,
                    },
                    cancellation,
                )
            })
            .await
            .change_context_lazy(|| failure_context(domain, "state capture execution failed"))?;
        read.change_context_lazy(|| {
            failure_context(domain, "backup state section operation failed")
        })
    }

    /// Checkpoint the branch lifecycles a cut of `primaries` reads, before the capture takes its
    /// shares: the checkpoints run on the entities' own tasks, which take charges of their own,
    /// so the capture never holds its shares while it waits for them.
    async fn checkpoint_cut_lifecycles(
        &self,
        domain: &DomainName,
        quiesced: bool,
        primaries: &ahash::HashSet<NodeUnitRef>,
        progress: &mut CutProgress,
        checkpointing: impl FnMut(Option<&NodeUnitRef>) + Send,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        let checkpoint_primaries = primaries
            .iter()
            .filter(|primary| {
                quiesced
                    || matches!(
                        primary.node.kind,
                        ModelKind::Inferencer | ModelKind::Parametrizer
                    )
            })
            .cloned()
            .collect::<ahash::HashSet<_>>();
        if checkpoint_primaries.is_empty() {
            return Ok(());
        }
        progress.enter(CutPhase::LifecycleCheckpoints);
        self.inner
            .runtime
            .checkpoint_backup_branch_lifecycles(
                domain,
                quiesced,
                &checkpoint_primaries,
                checkpointing,
            )
            .await
            .change_context_lazy(|| {
                failure_context(domain, "backup state section operation failed")
            })
    }

    /// When nothing can take any more what this node keeps for a coordinator from now on: past the
    /// backup command's whole retry validity nothing can retry the command that would take it. Until
    /// then it waits for its coordinator for as long as the coordinator's run lives.
    fn capture_expiry(&self) -> Instant {
        Instant::now() + self.cluster_parameters().command_retry_validity()
    }

    /// Promises a coordinator the room of what it captures here, once this node's staging area has
    /// it. The wait lasts as long as whoever holds the room needs it, and ends without the promise
    /// only when the coordinator gives up on its request.
    pub(super) async fn handle_capture_room_request(
        &self,
        peer: &nervix_models::ClusterNodeName,
        request: ReserveCaptureRoom,
    ) -> Result<(), StagingRoomRefusal> {
        if self.inner.consensus.current_leader().await.as_ref() != Some(peer) {
            return Err(StagingRoomRefusal::NotLeader);
        }
        let staging = self.inner.runtime.snapshot_staging();
        let claimed = staging
            .claim(StagingNeed::of_file(request.room_bytes))
            .await;
        // The area refuses only what it can never hold.
        let Ok(claim) = claimed else {
            return Err(StagingRoomRefusal::LargerThanArea {
                asked_bytes: request.room_bytes,
                area_bytes: staging.area_bytes(),
            });
        };
        let promised = self.inner.coordinated_captures.promise(
            request.coordination,
            claim,
            self.capture_expiry(),
        );
        if promised.is_err() {
            return Err(StagingRoomRefusal::Released);
        }
        self.announce_backup_stage();
        Ok(())
    }

    /// Captures this node's share of a cut, and keeps it until its coordinator fetched it.
    pub(crate) async fn handle_backup_capture_request(
        &self,
        peer: &nervix_models::ClusterNodeName,
        request: CaptureDomainStateRequest,
        checkpointing: impl FnMut(Option<&NodeUnitRef>) + Send,
    ) -> Result<DomainStateCapture, RemoteOperationFailure> {
        let mut progress = CutProgress::at(
            request.domain.clone(),
            CaptureContext::Owner {
                node: self.inner.consensus.local_node_id().clone(),
                coordination: request.coordination.clone(),
            },
            CutPhase::RevisionWait,
            Instant::now(),
        );
        let result: Result<_, Report<RemoteOperationFailure>> = async {
            if self.inner.consensus.current_leader().await.as_ref() != Some(peer) {
                return Err(failed(
                    &request.domain,
                    "capture coordinator is not the current leader",
                ));
            }
            // The owner applies the cut's revision when its Raft log reaches it. A slow owner costs
            // the cut latency; the coordinator's cut deadline bounds the whole capture.
            wait_for_capture_revision(
                &request.domain,
                request.revision,
                self.inner.consensus.subscribe_applied(),
            )
            .await?;
            progress.enter(CutPhase::ClusterStateApply);
            self.apply_current_cluster_state()
                .await
                .change_context_lazy(|| {
                    failure_context(&request.domain, "backup state section operation failed")
                })?;
            if self.inner.consensus.current_leader().await.as_ref() != Some(peer) {
                return Err(failed(
                    &request.domain,
                    "capture coordinator is not the current leader",
                ));
            }
            progress.enter(CutPhase::ConfigurationCapture);
            let Some(capture) = self.inner.consensus.configuration_capture().await else {
                return Err(failed(&request.domain, "configuration is unavailable"));
            };
            let status = capture
                .domains
                .get(&request.domain)
                .ok_or_else(|| failed(&request.domain, "domain is unavailable"))?
                .status
                .clone();
            // Only a placement's scheduled primary archives it, so a replica's copy is never read: its
            // admission or storage refusal could only fail the cut.
            let mut primaries = ahash::HashSet::default();
            let scheduled = capture.schedule.domain(&request.domain);
            if let Some(scheduled) = scheduled {
                let local_node = self.inner.consensus.local_node_id();
                primaries.extend(scheduled.placement.primary_units_on(local_node));
            }
            #[cfg(feature = "testing")]
            self.inner
                .runtime
                .pause_backup_copy_if_armed(
                    &request.domain,
                    self.inner.consensus.local_node_id(),
                    crate::fault_injection::BackupCopyBoundary::Start,
                )
                .await;
            if request.quiesced {
                // The other owners capture beside this one, and keys may still move between them.
                // From here on until the domain runs again, a key this node takes over stays where
                // it came from as well, so the capture of that node holds what this one misses.
                self.inner
                    .runtime
                    .hold_domain_for_capture(&request.domain)
                    .change_context_lazy(|| {
                        failure_context(&request.domain, "backup state section operation failed")
                    })?;
            }
            // Admit capture and staging together. The cut can hold the state while staging writes
            // it, and a capture that needs more releases its attempt before waiting.
            self.checkpoint_cut_lifecycles(
                &request.domain,
                request.quiesced,
                &primaries,
                &mut progress,
                checkpointing,
            )
            .await?;
            let metadata_share = self
                .inner
                .runtime
                .backup_capture_metadata_bytes(&request.domain, &primaries)
                .await
                .change_context_lazy(|| {
                    failure_context(&request.domain, "state capture sizing failed")
                })?;
            let bulk_share = self
                .inner
                .runtime
                .backup_capture_bulk_bytes(&request.domain, &primaries);
            let promised = self
                .inner
                .coordinated_captures
                .promised(&request.coordination);
            let space = match (request.purpose, promised) {
                (CapturePurpose::Measure, _) => CaptureSpace::Counted,
                (CapturePurpose::Stage, Some(claim)) => CaptureSpace::Promised(claim),
                (CapturePurpose::Stage, None) => CaptureSpace::Free,
            };
            if let CaptureSpace::Promised(claim) = &space {
                // Files of other work may lie in the promised room meanwhile. They end by
                // themselves, and the capture waits for them before it holds any memory they may
                // still need.
                progress.enter(CutPhase::StagingRoom);
                claim.call_in().await;
            }
            let captured = {
                let shared = SharedProgress::new(&mut progress);
                let attempt = CaptureAttempt {
                    request: &request,
                    status: &status,
                    primaries: &primaries,
                    scheduled,
                    space: &space,
                    progress: &shared,
                };
                let executor = self.inner.runtime.executor();
                let domain = &request.domain;
                let working = metadata_share.checked_add(bulk_share).ok_or_else(|| {
                    Report::new(failure_context(domain, "state capture size overflowed"))
                })?;
                executor
                    .within_allowance(DataKind::Quiesce, working, |working| async move {
                        self.capture_and_stage(&working, attempt).await
                    })
                    .await
            };
            if let CaptureSpace::Promised(claim) = &space {
                claim.lend();
            }
            let captured = captured.change_context_lazy(|| {
                failure_context(&request.domain, "state capture admission failed")
            })?;
            let share = match captured {
                Ok(share) => share,
                Err(error) if SnapshotStagingError::no_room_now_beneath(&error) => {
                    // The capture let go of all it held. Its coordinator starts over once every
                    // node promised it the room.
                    tracing::info!(
                        domain = %request.domain,
                        coordination = %request.coordination,
                        "the staging area has no room for this node's share of a backup now"
                    );
                    return Ok(DomainStateCapture::NoRoomNow);
                }
                Err(error) => return Err(error),
            };
            let answer = match request.purpose {
                CapturePurpose::Stage => DomainStateCapture::Staged,
                CapturePurpose::Measure => DomainStateCapture::Measured { room: share.room() },
            };
            self.inner
                .coordinated_captures
                .keep(
                    request.coordination.clone(),
                    request.domain.clone(),
                    request.revision,
                    share,
                    self.capture_expiry(),
                )
                .change_context_lazy(|| {
                    failure_context(&request.domain, "the captured state has no coordinator")
                })?;
            self.announce_backup_stage();
            #[cfg(feature = "testing")]
            self.inner
                .runtime
                .pause_backup_copy_if_armed(
                    &request.domain,
                    self.inner.consensus.local_node_id(),
                    crate::fault_injection::BackupCopyBoundary::End,
                )
                .await;
            Ok(answer)
        }
        .await;
        match &result {
            Ok(_) => progress.log_completed(),
            Err(_) => progress.log_failed(),
        }
        result.map_err(project_failure)
    }

    /// One attempt at this node's share of a cut and its staging, charging everything through
    /// `executor`, which draws from the capture's shares. Everything it holds ends with it, the
    /// share's file included.
    async fn capture_and_stage(
        &self,
        executor: &Executor,
        attempt: CaptureAttempt<'_, '_>,
    ) -> Result<CapturedShare, Report<RemoteOperationFailure>> {
        let CaptureAttempt {
            request,
            status,
            primaries,
            scheduled,
            space,
            progress,
        } = attempt;
        let state = self
            .capture_local_state(
                executor,
                LocalCut {
                    domain: &request.domain,
                    quiesced: request.quiesced,
                    status,
                    primaries,
                },
                progress,
            )
            .await?;
        progress.lock().enter(CutPhase::Staging);
        let staging = self.inner.runtime.snapshot_staging();
        let mut capture = SectionCapture::into_volume(&request.domain, space.volume(staging));
        self.stage_guest_state_sections(
            executor,
            &mut capture,
            state.guest_saves,
            scheduled,
            request,
        )
        .await?;
        self.stage_native_metadata_sections(
            executor,
            &mut capture,
            state.native_metadata,
            scheduled,
            request,
        )
        .await?;
        match state.materialized {
            CapturedMaterializedState::Current(captured) => {
                self.stage_materialized_sections(
                    executor,
                    &mut capture,
                    captured,
                    scheduled,
                    request,
                )
                .await?;
            }
            CapturedMaterializedState::Stored(captured) => {
                self.stage_stored_materialized_sections(
                    executor,
                    &mut capture,
                    captured,
                    scheduled,
                    request,
                )
                .await?;
            }
        }
        self.stage_branch_state_sections(
            executor,
            &mut capture,
            state.branch_states,
            scheduled,
            request,
        )
        .await?;
        capture.finish(staging.area_bytes()).await
    }

    pub(crate) async fn handle_backup_inventory_request(
        &self,
        peer: &nervix_models::ClusterNodeName,
        request: CaptureInventoryRequest,
    ) -> Result<Vec<CapturedSectionInventory>, RemoteOperationFailure> {
        let progress = CutProgress::at(
            request.domain.clone(),
            CaptureContext::Owner {
                node: self.inner.consensus.local_node_id().clone(),
                coordination: request.coordination.clone(),
            },
            CutPhase::OwnerInventory,
            Instant::now(),
        );
        let result: Result<_, Report<RemoteOperationFailure>> = async {
            if self.inner.consensus.current_leader().await.as_ref() != Some(peer) {
                return Err(failed(
                    &request.domain,
                    "inventory coordinator is not the current leader",
                ));
            }
            self.inner
                .coordinated_captures
                .inventory(&request.coordination, &request.domain)
                .ok_or_else(|| {
                    failed(
                        &request.domain,
                        "the node keeps no captured state of this backup",
                    )
                })
        }
        .await;
        match &result {
            Ok(_) => progress.log_completed(),
            Err(_) => progress.log_failed(),
        }
        result.map_err(project_failure)
    }

    /// Gives back what `request`'s coordination needs no longer here.
    pub(in crate::application) fn release_staged_backup_sections(
        &self,
        request: ReleaseCapturedSections,
    ) {
        self.inner.coordinated_captures.release(
            request.coordination,
            &request.released,
            self.capture_expiry(),
        );
        // The node remembers a coordination that released everything until its expiry, which the
        // retention of what it keeps has to learn.
        self.announce_backup_stage();
    }

    /// Where a section its coordinator asks for lies. It stays until the coordinator releases it, so
    /// a fetch that failed on its way can be repeated.
    pub(super) fn captured_backup_section(
        &self,
        peer: &nervix_models::ClusterNodeName,
        request: &FetchCapturedSection,
    ) -> Option<PlacedSection> {
        if request.coordination.coordinator() != peer {
            return None;
        }
        // A path the archive refuses names no captured section either.
        let Ok(path) = SectionPath::parse(&request.path) else {
            return None;
        };
        self.inner
            .coordinated_captures
            .section(&request.coordination, &request.domain, &path)
    }

    /// Refuses a restore's installation unless its admitted leader asks for it, and waits until this
    /// node knows the restore.
    async fn admit_restore_installation(
        &self,
        peer: &nervix_models::ClusterNodeName,
        domain: &DomainName,
        authority: &RestoreStateAuthority,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        if peer != &authority.leader {
            return Err(failed(
                domain,
                "state installer differs from the admitted leader",
            ));
        }
        self.wait_for_restore_installation_revision(authority, domain)
            .await?;
        self.inner
            .consensus
            .with_restore_state_installation(domain, authority, || ())
            .change_context_lazy(|| {
                failure_context(domain, "backup state section operation failed")
            })
    }

    /// Takes one step of a restore's installation on this node: the upload of one checkpoint into its
    /// state store, or the publication of all that was uploaded.
    pub(crate) async fn handle_restore_state_install_request(
        &self,
        peer: &nervix_models::ClusterNodeName,
        request: InstallRestoredStateRequest,
    ) -> Result<(), RemoteOperationFailure> {
        let InstallRestoredStateRequest {
            coordination,
            domain,
            authority,
            action,
        } = request;
        let upload = RestoredUploadIdentity {
            upload: coordination,
            domain,
            authority,
        };
        self.take_installation_step(peer, &upload, action)
            .await
            .map_err(project_failure)
    }

    async fn take_installation_step(
        &self,
        peer: &nervix_models::ClusterNodeName,
        upload: &RestoredUploadIdentity,
        action: InstallRestoredStateAction,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        self.admit_restore_installation(peer, &upload.domain, &upload.authority)
            .await?;
        match action {
            InstallRestoredStateAction::Publish { inventory } => {
                self.publish_restored_state_generation(&upload.domain, &upload.authority, inventory)
                    .await
            }
            InstallRestoredStateAction::Begin {
                placement,
                branch_fingerprint,
                revision,
                length,
                digest,
            } => {
                if placement.domain != upload.domain {
                    return Err(failed(
                        &upload.domain,
                        "restored placement belongs to another domain",
                    ));
                }
                let checkpoint = RestoredRuntimeState {
                    placement,
                    branch_fingerprint: branch_fingerprint
                        .map(nervix_models::BranchKeyFingerprint::new),
                    revision,
                    length,
                    digest,
                };
                self.begin_restored_checkpoint(upload, checkpoint).await?;
                // The upload ends with its coordinator's run, which the retention of what the node
                // keeps has to learn.
                self.announce_backup_stage();
                Ok(())
            }
            InstallRestoredStateAction::Chunk { offset, payload } => {
                self.append_restored_chunk(upload, offset, payload).await
            }
            InstallRestoredStateAction::Finish => self.finish_restored_checkpoint(upload).await,
        }
    }

    /// Waits until this node's Raft state machine applied `authority`'s generation, for as long as
    /// that takes: a node that applies the leader's log slowly costs the restore latency. Only the
    /// end of the applied revision's publisher ends the wait sooner.
    async fn wait_for_restore_installation_revision(
        &self,
        authority: &RestoreStateAuthority,
        domain: &DomainName,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        let mut applied = self.inner.consensus.subscribe_applied();
        loop {
            nervix_primitives::task::consume_budget().await;
            if *applied.borrow_and_update() >= authority.generation {
                return Ok(());
            }
            applied
                .changed()
                .await
                .map_err(|_| failed(domain, "restore installation authority is unavailable"))?;
        }
    }

    /// Releases what nothing can take any more: the captures, promised room and uploads whose
    /// coordinator's run ended, as membership and the interconnect decide, and the captures and
    /// promised room past their command's retry validity. Returns what the stages that remain wait
    /// for: the earliest expiry and every remote coordinator run whose end releases one of them.
    pub(in crate::application) fn sweep_captured_backup_sections(&self) -> StageRetention {
        let now = Instant::now();
        let local = self.inner.consensus.local_node_id();
        let mut retention = StageRetention::default();
        self.inner
            .coordinated_captures
            .retain(|coordination, expires_at| {
                let keep = expires_at > now && self.coordinator_run_lives(coordination, local);
                if keep {
                    retention.waits_until(expires_at);
                    retention.waits_for_run_of(coordination, local);
                }
                keep
            });
        // An upload ends sooner with its installation, whose generation the state store retains only
        // for as long as the restore applies.
        for upload in self.inner.runtime.restored_uploads_in_progress() {
            if self.coordinator_run_lives(&upload.upload, local) {
                retention.waits_for_run_of(&upload.upload, local);
            } else {
                self.inner.runtime.end_restored_upload(&upload);
            }
        }
        retention
    }

    /// Changes after every capture, promise of room, release and upload. Subscribe before sweeping
    /// the stages.
    pub(in crate::application) fn subscribe_backup_stage_additions(&self) -> watch::Receiver<u64> {
        self.inner.backup_stage_additions.subscribe()
    }

    fn announce_backup_stage(&self) {
        // The value only marks a change.
        self.inner.backup_stage_additions.send_modify(|version| {
            *version = version
                .checked_add(1)
                .assured("the process cannot capture u64::MAX backup stages");
        });
    }

    /// Whether the run that coordinates `coordination` still lives: this node's own run, or a
    /// peer's run the interconnect is still bound to while membership keeps its node.
    fn coordinator_run_lives(
        &self,
        coordination: &nervix_models::CoordinationIdentity,
        local: &nervix_models::ClusterNodeName,
    ) -> bool {
        let coordinator = coordination.coordinator();
        if coordinator == local {
            return true;
        }
        self.inner.interconnect.target_is_live(coordinator)
            && self.inner.interconnect.peer_run(coordinator) == Some(coordination.process_epoch())
    }
}

/// What the backup stages a node keeps wait for: the earliest instant one expires, and the remote
/// coordinator runs whose end releases one.
#[derive(Debug, Default)]
pub(in crate::application) struct StageRetention {
    pub(in crate::application) next_expiry: Option<Instant>,
    pub(in crate::application) coordinators: BTreeSet<CoordinatorRun>,
}

/// A remote coordinator's run that a stage waits for: the node and its process epoch.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::application) struct CoordinatorRun {
    pub(in crate::application) node: nervix_models::ClusterNodeName,
    pub(in crate::application) epoch: u64,
}

impl StageRetention {
    fn waits_until(&mut self, expires_at: Instant) {
        self.next_expiry = Some(match self.next_expiry {
            Some(earlier) if earlier <= expires_at => earlier,
            _ => expires_at,
        });
    }

    fn waits_for_run_of(
        &mut self,
        coordination: &nervix_models::CoordinationIdentity,
        local: &nervix_models::ClusterNodeName,
    ) {
        let coordinator = coordination.coordinator();
        if coordinator != local {
            self.coordinators.insert(CoordinatorRun {
                node: coordinator.clone(),
                epoch: coordination.process_epoch(),
            });
        }
    }
}

pub(super) fn failure_context(domain: &DomainName, reason: &str) -> RemoteOperationFailure {
    RemoteOperationFailure::failed(RemoteOperationSubject::domain(domain), reason.to_string())
}

pub(super) fn failed(domain: &DomainName, reason: &str) -> Report<RemoteOperationFailure> {
    Report::new(failure_context(domain, reason))
}

/// Project only when the handler returns its fixed wire outcome. The local report retains
/// typed causes; the wire's reason carries their rendered chain without repeating its subject.
fn project_failure(report: Report<RemoteOperationFailure>) -> RemoteOperationFailure {
    let mut projected = report.current_context().clone();
    if let RemoteOperationFailure::Failed { reason, .. } = &mut projected {
        for cause in report
            .frames()
            .filter_map(|frame| match frame.kind() {
                FrameKind::Context(context) => Some(context),
                FrameKind::Attachment(_) => None,
            })
            .skip(1)
        {
            reason.push_str(": ");
            reason.push_str(&cause.to_string());
        }
    }
    projected
}

/// Waits until this node's Raft state machine applied `revision`, for as long as it takes; only
/// the end of the applied revision's publisher ends the wait sooner.
async fn wait_for_capture_revision(
    domain: &DomainName,
    revision: u64,
    mut applied: watch::Receiver<u64>,
) -> Result<(), Report<RemoteOperationFailure>> {
    loop {
        nervix_primitives::task::consume_budget().await;
        if *applied.borrow_and_update() >= revision {
            return Ok(());
        }
        applied
            .changed()
            .await
            .map_err(|_| failed(domain, "capture revision authority is unavailable"))?;
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod section_properties;

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use std::{task::Poll, time::Duration};

    use meticulous::ResultExt as _;

    use super::*;

    #[test]
    fn a_capture_failure_keeps_its_typed_cause_until_the_wire_projection() {
        let domain = DomainName::parse("capture_failure").assured("valid domain");
        let report = Report::new(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "checkpoint permission denied",
        ))
        .change_context(failure_context(&domain, "state capture failed"));
        assert_eq!(
            report
                .downcast_ref::<std::io::Error>()
                .expect("typed I/O cause")
                .kind(),
            std::io::ErrorKind::PermissionDenied
        );
        let projected = project_failure(report);
        assert_eq!(
            projected,
            RemoteOperationFailure::failed(
                RemoteOperationSubject::domain(&domain),
                "state capture failed: checkpoint permission denied"
            )
        );
    }

    #[nervix_primitives::test]
    async fn capture_waits_until_the_selected_revision_is_applied() {
        let domain = DomainName::parse("capture_wait").assured("domain is valid");
        let (sender, applied) = watch::channel(7);
        let mut capture = Box::pin(wait_for_capture_revision(&domain, 9, applied));
        assert!(matches!(futures_util::poll!(&mut capture), Poll::Pending));
        sender.send(8).assured("capture retains its receiver");
        assert!(matches!(futures_util::poll!(&mut capture), Poll::Pending));
        sender.send(9).assured("capture retains its receiver");
        capture
            .await
            .assured("the selected revision permits capture");
    }

    #[nervix_primitives::test]
    async fn capture_refuses_when_the_applied_revision_owner_ends() {
        let domain = DomainName::parse("capture_closed").assured("domain is valid");
        let (sender, applied) = watch::channel(7);
        drop(sender);
        let failure = wait_for_capture_revision(&domain, 9, applied)
            .await
            .err()
            .assured("a closed authority cannot reach the selected revision");
        assert!(
            failure
                .to_string()
                .contains("capture revision authority is unavailable")
        );
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn capture_waits_for_an_owner_however_long_it_takes_to_apply_the_revision() {
        let domain = DomainName::parse("capture_slow").assured("domain is valid");
        let (sender, applied) = watch::channel(7);
        let mut capture = Box::pin(wait_for_capture_revision(&domain, 9, applied));
        nervix_primitives::time::advance(Duration::from_secs(600)).await;
        assert!(matches!(futures_util::poll!(&mut capture), Poll::Pending));
        sender.send(9).assured("capture retains its receiver");
        capture
            .await
            .assured("a slow owner's applied revision permits capture");
    }

    /// A cut's pause has every live node apply the paused state before the drain asks, so each
    /// step of the drain reads, or flushes, the admitted work its node already holds. Were a step
    /// to install the current runtime state, every node's answer would wait for that node's
    /// installation and for every live node to prepare and ready its revision.
    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn a_drain_step_answers_without_installing_runtime_state() {
        use nervix_interconnect::backup::BackupCutDrainStep;
        use nervix_recovery::Discarded as _;

        use crate::application::test_fixtures::{
            TestService, build_test_service_with_fault_injection,
        };

        let faults = crate::FaultInjection::default();
        let TestService {
            service,
            registry,
            path,
        } = build_test_service_with_fault_injection(true, faults.clone()).await;
        let coordinator = service.inner.consensus.local_node_id().clone();
        let domain = DomainName::parse("default").assured("the fixture domain name is valid");
        faults.pause_runtime_installation_on(coordinator.clone());

        // The standing quiet step announces the node's reading and never answers.
        let (announced, mut readings) = watch::channel(None);
        let quiet = service.answer_backup_cut_drain(
            &coordinator,
            &domain,
            BackupCutDrainStep::Quiet,
            |status| {
                announced.send_replace(Some(status));
            },
        );
        let installation = faults.wait_for_runtime_installation_pause(&coordinator);
        nervix_primitives::select! {
            biased;
            reading = readings.wait_for(Option::is_some) => {
                let reading = reading.assured("the quiet step keeps its announcing sender");
                let status = reading.as_ref().assured("the wait ended on a reading");
                assert!(!status.holds_admitted_work(), "Quiet: {status:?}");
            }
            answered = quiet => {
                panic!("the standing quiet step answered: {answered:?}");
            }
            () = installation => {
                panic!("the quiet step began a runtime installation");
            }
        }

        for step in [BackupCutDrainStep::Confirm, BackupCutDrainStep::StillQuiet] {
            let answer = service.answer_backup_cut_drain(&coordinator, &domain, step, |_| {});
            let installation = faults.wait_for_runtime_installation_pause(&coordinator);
            nervix_primitives::select! {
                biased;
                status = answer => {
                    let status = status.assured("the leader's question to its own node is answered");
                    assert!(!status.holds_admitted_work(), "{step:?}: {status:?}");
                    assert_eq!(status.force_flush_obligations, 0, "{step:?}: {status:?}");
                }
                () = installation => {
                    panic!("the {step:?} step began a runtime installation");
                }
            }
        }
        faults.release_runtime_installation_pause(&coordinator);
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    /// Keeps a share of `domain` for `coordination` on `service`: one Kafka offsets section of three
    /// bytes.
    async fn keep_kafka_offsets(
        service: &SessionServiceImpl,
        coordination: nervix_models::CoordinationIdentity,
        domain: &DomainName,
    ) {
        let staging = service.inner.runtime.snapshot_staging();
        let mut capture = SectionCapture::into_volume(domain, staging.volume());
        capture
            .record(
                service.inner.runtime.executor(),
                SectionPath::domain_record(domain),
                RecordKind::KafkaOffsets,
                vec![1, 2, 3],
            )
            .await
            .assured("a three-byte section fits the staging area");
        let share = capture
            .finish(staging.area_bytes())
            .await
            .assured("the share completes");
        service
            .inner
            .coordinated_captures
            .keep(
                coordination,
                domain.clone(),
                1,
                share,
                Instant::now() + Duration::from_secs(3600),
            )
            .assured("the coordination still runs");
    }

    /// A stage waits for its coordinator for as long as the coordinator's run lives: the sweep
    /// keeps it, and the coordinator's release ends it at once when its backup ends. A stage
    /// whose coordinator left the cluster can never be taken, so the sweep releases it.
    #[nervix_primitives::test]
    async fn a_stage_waits_for_its_live_coordinator_until_the_coordinator_releases_it() {
        use nervix_recovery::Discarded as _;

        use crate::application::test_fixtures::{TestService, build_test_service};

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(false).await;
        let domain = DomainName::parse("default").assured("the fixture domain name is valid");
        let local = service
            .inner
            .interconnect
            .next_coordination_identity()
            .assured("the fixture transport issues a coordination identity");
        let departed = nervix_models::CoordinationIdentity::new(
            nervix_models::ClusterNodeName::parse("departed-node")
                .assured("the fixture node name is valid"),
            7,
            1,
        );
        keep_kafka_offsets(&service, local.clone(), &domain).await;
        keep_kafka_offsets(&service, departed.clone(), &domain).await;
        let keeps = |coordination| {
            service
                .inner
                .coordinated_captures
                .inventory(coordination, &domain)
                .is_some()
        };

        service.sweep_captured_backup_sections();
        assert!(
            keeps(&local),
            "a stage whose coordinator's run lives survives the sweep"
        );
        assert!(
            !keeps(&departed),
            "a stage whose coordinator left the cluster is released by the sweep"
        );

        service.release_staged_backup_sections(ReleaseCapturedSections {
            coordination: local.clone(),
            released: ReleasedCapture::Domain(domain.clone()),
        });
        assert!(
            !keeps(&local),
            "the coordinator's release ends what its coordination staged"
        );
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    #[test]
    fn every_captured_state_kind_names_its_archive_content_and_back() {
        let kinds = [
            CapturedStateSectionKind::InferencerDescriptor,
            CapturedStateSectionKind::InferencerTensorValues,
            CapturedStateSectionKind::WasmDescriptor,
            CapturedStateSectionKind::KafkaOffsets,
            CapturedStateSectionKind::BranchLifecycle,
            CapturedStateSectionKind::WasmGuestBlob,
            CapturedStateSectionKind::MaterializedDescriptor,
            CapturedStateSectionKind::MaterializedIdentities,
            CapturedStateSectionKind::MaterializedColumns,
            CapturedStateSectionKind::DeduplicatorDescriptor,
            CapturedStateSectionKind::DeduplicatorKeys,
            CapturedStateSectionKind::WindowDescriptor,
            CapturedStateSectionKind::WindowInputRows,
            CapturedStateSectionKind::WindowArgumentColumns,
        ];
        for kind in kinds {
            assert_eq!(section_kind(section_content(kind)), Some(kind));
        }
        assert_eq!(
            section_kind(SectionContent::Plexus),
            None,
            "configuration never travels as captured runtime state"
        );
    }
}
