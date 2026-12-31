//! The staging room a restore waits for before it reads its archive, and the archive staged in it.
//!
//! A restore asks for its room once: for its archive, and beside it for the checkpoints it converts
//! from the archive one after another. It holds nothing else while it waits, and it has read none of
//! its stream yet, so a full staging area holds the stream back. Once the restore has its room,
//! nothing it writes in the staging area waits for room again or is refused for want of it.
//!
//! Layer: control plane.
//! - **Owns.** How much room a restore asks for, what ends its wait, and the staged archive together
//!   with the room kept beside it.
//! - **Depends on.** This node's staging area, the intake of a stream's chunks, the retry validity of
//!   an execution reference, and which node leads the cluster.
//! - **Must not know.** What an archive holds, how its state is converted, or which transport carried
//!   its bytes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::time::Duration;

use arch_into::ArchInto as _;
use bytes::Bytes;
use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_execution::{ChargedBytes, DataKind, Executor};
use nervix_models::{CommandExecutionReference, Restore, RestoreMode, RestoreState};
use nervix_primitives::{
    sync::Arc,
    time::{Instant, timeout_at},
};
use nervix_recovery::Reported as _;
use tracing::info;

use super::{
    RestoreAnswer, RestoreRequest,
    archives::{RestoreStaging, RestoreStagingWriter, StagingFailure, StagingRefusal},
};
use crate::{
    application::{
        backup::retained::RetainedArtifact, domain_clock::time_until,
        session_service::SessionServiceImpl,
    },
    runtime::{
        SnapshotStaging, SnapshotStagingError, StagedArtifact, StagedSnapshotWriter, StagingClaim,
        StagingNeed,
    },
};

/// How a restore's wait for its staging room ended.
pub(super) enum RestoreRoom {
    /// The room is the restore's, and its archive can be read into it.
    Held(ArchiveRoom),
    /// The restore reads no archive and is answered with this.
    Answered(RestoreAnswer),
}

/// The staging room of a restore that has not staged its archive yet.
pub(super) struct ArchiveRoom {
    claim: StagingClaim,
    executor: Executor,
}

/// A restore's archive as it is written into the restore's room.
pub(super) struct ArchiveWriter {
    writer: StagedSnapshotWriter,
    room: ArchiveRoom,
}

/// A restore's archive in this node's staging area, with the room beside it that the restore
/// converts archived state in. The room is the restore's for as long as anything can still read the
/// archive for it.
pub(in crate::application) struct StagedRestoreArchive {
    file: Arc<StagedArtifact>,
    claim: StagingClaim,
}

impl StagedRestoreArchive {
    /// The archive's file, which holds its own part of the room for as long as anyone reads it.
    pub(super) fn file(&self) -> &Arc<StagedArtifact> {
        &self.file
    }

    /// The restore's room. What the archive does not hold of it is kept for the restore's
    /// checkpoints, which are given it at once.
    pub(super) fn claim(&self) -> &StagingClaim {
        &self.claim
    }
}

impl RetainedArtifact for StagedRestoreArchive {
    fn length(&self) -> u64 {
        self.file.length()
    }

    fn digest(&self) -> [u8; 32] {
        self.file.digest()
    }
}

impl RestoreStaging for ArchiveRoom {
    type Writer = ArchiveWriter;

    async fn open(self, length: u64) -> Result<ArchiveWriter, Report<StagingFailure>> {
        let file = self
            .claim
            .hold(length)
            .await
            .change_context(StagingFailure)?;
        let writer = file.open().await.change_context(StagingFailure)?;
        Ok(ArchiveWriter { writer, room: self })
    }
}

impl RestoreStagingWriter for ArchiveWriter {
    type Artifact = StagedRestoreArchive;

    /// Admits each bounded archive piece in Data for the duration of its write.
    async fn write(&mut self, bytes: Bytes) -> Result<(), Report<StagingFailure>> {
        let chunk = self
            .room
            .executor
            .limits()
            .bulk_chunk_bytes
            .as_u64()
            .min(self.room.executor.data_limits().data.as_u64());
        let chunk = usize::try_from(chunk).verified("a bounded archive chunk fits usize");
        for piece in bytes.chunks(chunk) {
            nervix_primitives::task::consume_budget().await;
            let length: u64 = piece.len().arch_into();
            let charge = self
                .room
                .executor
                .reserve(DataKind::Source, length)
                .await
                .change_context(StagingFailure)?;
            self.writer
                .write_chunk(ChargedBytes::from_owned(piece.to_vec(), charge))
                .await
                .change_context(StagingFailure)?;
        }
        Ok(())
    }

    async fn finish(self) -> Result<StagedRestoreArchive, Report<StagingFailure>> {
        let file = self
            .writer
            .finish_artifact()
            .await
            .change_context(StagingFailure)?;
        Ok(StagedRestoreArchive {
            file: Arc::new(file),
            claim: self.room.claim,
        })
    }
}

/// The room `restore` asks for: the file of its archive of `archive_bytes`, and, when it installs
/// archived state, the file of a checkpoint of up to `checkpoint_bytes` beside it.
///
/// A checkpoint that finds less room is written in pieces, so the restore asks for no more beside its
/// archive than the area has there. An archive that fills the whole area leaves nothing, which the
/// restore's plan refuses only when the archive holds state to convert.
fn needed_room(
    restore: &Restore,
    archive_bytes: u64,
    checkpoint_bytes: u64,
    area_bytes: u64,
) -> StagingNeed {
    let archive = StagingNeed::of_file(archive_bytes);
    let installs_state =
        restore.mode == RestoreMode::Apply && restore.state != RestoreState::ConfigurationOnly;
    if !installs_state {
        return archive;
    }
    let both = archive.and(StagingNeed::of_file(checkpoint_bytes));
    both.min(StagingNeed::of_file(area_bytes)).max(archive)
}

/// Waits until `staging` promises `needed`, and until the files that borrowed any of that room gave
/// it back.
async fn claimed_room(
    staging: &SnapshotStaging,
    needed: StagingNeed,
    reference: &CommandExecutionReference,
) -> Result<StagingClaim, Report<SnapshotStagingError>> {
    let claim = match staging.claim_now(needed)? {
        Some(claim) => claim,
        None => {
            info!(
                execution_reference = %reference,
                mebibytes = needed.mebibytes(),
                "a restore waits until the staging area has room for its archive"
            );
            staging.claim(needed).await?
        }
    };
    claim.call_in().await;
    Ok(claim)
}

impl SessionServiceImpl {
    /// Waits for the staging room of the restore `request` asks for, before any of its archive is
    /// read.
    ///
    /// The wait ends without the room when this node stops leading, because the restore then belongs
    /// to another node, and when the retry validity of the restore's execution reference ends,
    /// because no node would admit the restore any more. A caller that goes away withdraws the wait
    /// by dropping it. Room that is there now is taken whatever the reference allows, which is for
    /// the restore's admission to judge.
    pub(super) async fn claim_restore_room(&self, request: &RestoreRequest) -> RestoreRoom {
        let staging = self.inner.runtime.snapshot_staging();
        let executor = self.inner.runtime.executor();
        let archive_bytes = request.archive.total_bytes.get();
        let needed = needed_room(
            &request.restore,
            archive_bytes,
            executor.limits().snapshot_section_bytes.as_u64(),
            staging.area_bytes(),
        );
        let valid_for = match self.restore_retained_until(&request.reference) {
            Some(valid_until) => time_until(valid_until),
            // No node admits a reference that names no time, so nothing is worth waiting for.
            None => Duration::ZERO,
        };
        let deadline = Instant::now() + valid_for;
        let waited = nervix_primitives::declare_timer!(
            deadline,
            "A restore's wait for staging room ends with the retry validity of its execution \
             reference",
            timeout_at(deadline, async {
                nervix_primitives::select! {
                    biased;
                    () = self.leads_no_longer() => None,
                    claimed = claimed_room(staging, needed, &request.reference) => Some(claimed),
                }
            })
        )
        .await;
        let Ok(led) = waited else {
            return RestoreRoom::Answered(RestoreAnswer::Refused(StagingRefusal::NoRoomInTime {
                declared: archive_bytes,
            }));
        };
        let Some(claimed) = led else {
            return RestoreRoom::Answered(self.restore_led_elsewhere().await);
        };
        match claimed {
            Ok(claim) => RestoreRoom::Held(ArchiveRoom {
                claim,
                executor: executor.clone(),
            }),
            Err(refusal) => {
                Err::<(), _>(refusal).reported("claim the staging room of a restore");
                RestoreRoom::Answered(RestoreAnswer::Refused(StagingRefusal::TooLarge {
                    declared: archive_bytes,
                    limit: staging.area_bytes(),
                }))
            }
        }
    }

    /// Completes once this node does not lead the cluster, or stopped observing which node does.
    async fn leads_no_longer(&self) {
        let local = self.inner.consensus.local_node_id();
        let mut topology = self.inner.consensus.subscribe_topology();
        loop {
            nervix_primitives::task::consume_budget().await;
            let tenure = topology.leader_tenure();
            let leads = tenure
                .as_ref()
                .is_some_and(|tenure| tenure.leader_id() == local);
            if !leads || !topology.changed_tenure(tenure.as_ref()).await {
                return;
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{ExistingUserPolicy, RestoreLifecycle, RestoreScope};

    use super::*;

    const MIB: u64 = 1024 * 1024;
    const CHECKPOINT: u64 = 8 * MIB;

    fn restore(mode: RestoreMode, state: RestoreState) -> Restore {
        Restore {
            scope: RestoreScope::Cluster {
                existing_users: ExistingUserPolicy::Fail,
            },
            source: "cluster.nbk".to_string(),
            mode,
            state,
            lifecycle: RestoreLifecycle::Stopped,
        }
    }

    /// The MiB a restore of an archive of `archive` MiB asks an area of `area` MiB for.
    fn asked(mode: RestoreMode, state: RestoreState, archive: u64, area: u64) -> u64 {
        needed_room(&restore(mode, state), archive * MIB, CHECKPOINT, area * MIB).mebibytes()
    }

    #[test]
    fn a_restore_asks_for_a_checkpoint_beside_its_archive_as_far_as_the_area_has_one() {
        let installs = |archive, area| asked(RestoreMode::Apply, RestoreState::All, archive, area);
        assert_eq!(installs(3, 100), 11, "a whole checkpoint fits beside it");
        assert_eq!(installs(92, 100), 100);
        assert_eq!(installs(95, 100), 100, "five MiB are left beside it");
        assert_eq!(installs(100, 100), 100, "the archive leaves nothing");
        assert_eq!(
            installs(101, 100),
            101,
            "an archive beyond the area is asked for whole, and refused"
        );
    }

    #[test]
    fn a_restore_that_installs_no_state_asks_only_for_its_archive() {
        assert_eq!(
            asked(RestoreMode::DryRun, RestoreState::All, 3, 100),
            3,
            "a dry run only counts what it converts"
        );
        assert_eq!(
            asked(RestoreMode::Apply, RestoreState::ConfigurationOnly, 3, 100),
            3
        );
        assert_eq!(
            asked(
                RestoreMode::Apply,
                RestoreState::WithoutSourceOffsets,
                3,
                100
            ),
            11
        );
    }
}
