//! One node's share of a domain's cut, gathered section by section in one staged file.
//!
//! Layer: control plane.
//! - **Owns.** Which sections a share holds, where each lies in its file, and what a pass that only
//!   measures counts for a stored checkpoint it could not open.
//! - **Depends on.** The node's staged volumes, the executor's memory classes, and the archive's
//!   section paths and contents.
//! - **Must not know.** How a state becomes a section, or how a section reaches the coordinator.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeMap;

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_backup::{RecordKind, SectionContent, SectionPath};
use nervix_execution::{ChargedBytes, Executor};
use nervix_interconnect::{RemoteOperationFailure, backup::CaptureRoom};
use nervix_models::DomainName;
use nervix_primitives::sync::Arc;

use super::interconnect::{CapturedSectionInventory, failure_context, section_kind};
use crate::runtime::{
    SnapshotStagingError, StagedVolume, StagedVolumeWriter, StagingReservation, VolumePart,
};

/// One section of a share: what its bytes are, and where they lie in the share's file.
#[derive(Debug, Clone, Copy)]
struct CapturedSection {
    content: SectionContent,
    part: VolumePart,
}

/// One attempt at a node's share of a domain's cut.
pub(super) struct SectionCapture<'a> {
    domain: &'a DomainName,
    volume: StagedVolumeWriter,
    sections: BTreeMap<SectionPath, CapturedSection>,
}

impl<'a> SectionCapture<'a> {
    /// Starts a share of the cut of `domain` in the empty `volume`.
    pub(super) fn into_volume(domain: &'a DomainName, volume: StagedVolumeWriter) -> Self {
        Self {
            domain,
            volume,
            sections: BTreeMap::new(),
        }
    }

    /// Adds a record its caller encoded, once `executor` charged its bytes.
    pub(super) async fn record(
        &mut self,
        executor: &Executor,
        path: SectionPath,
        kind: RecordKind,
        bytes: Vec<u8>,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        let bytes = executor
            .charge_owned(
                executor.working_data_kind(nervix_execution::DataKind::Source),
                bytes,
            )
            .await
            .change_context_lazy(|| {
                failure_context(self.domain, "state section admission failed")
            })?;
        self.bytes(path, SectionContent::Record(kind), bytes).await
    }

    /// Adds a section whose bytes the caller holds under a charge.
    pub(super) async fn bytes(
        &mut self,
        path: SectionPath,
        content: SectionContent,
        bytes: ChargedBytes,
    ) -> Result<(), Report<RemoteOperationFailure>> {
        let part =
            self.volume.append(bytes).await.change_context_lazy(|| {
                failure_context(self.domain, "state section staging failed")
            })?;
        self.add(path, content, part);
        Ok(())
    }

    /// The share's file, for a section whose encoder writes into it. [`Self::add`] names the part
    /// the encoder answers.
    pub(super) fn volume(&mut self) -> &mut StagedVolumeWriter {
        &mut self.volume
    }

    /// Adds the section whose bytes are `part` of the share's file.
    pub(super) fn add(&mut self, path: SectionPath, content: SectionContent, part: VolumePart) {
        self.sections
            .insert(path, CapturedSection { content, part });
    }

    /// The room of the file a stored checkpoint of `bytes` is copied into before its sections are
    /// read from it. The file lies beside the share's, and is dropped before the next one is opened.
    ///
    /// A pass that only measures needs that file as well, because only the checkpoint's contents
    /// say how large its sections are. Without room for it, the pass counts the checkpoint's own
    /// length in their place and answers none.
    pub(super) fn checkpoint_room(
        &mut self,
        bytes: u64,
    ) -> Result<Option<StagingReservation>, Report<RemoteOperationFailure>> {
        let failure = || failure_context(self.domain, "a stored checkpoint could not be staged");
        let refused = match self.volume.file_beside(bytes) {
            Ok(room) => return Ok(Some(room)),
            Err(refused) => refused,
        };
        if !self.volume.only_counts() || !SnapshotStagingError::no_room_now_beneath(&refused) {
            return Err(refused.change_context(failure()));
        }
        self.volume
            .count_unread(bytes)
            .change_context_lazy(failure)?;
        Ok(None)
    }

    /// Completes the share, on a node whose whole staging area holds `area_bytes`.
    pub(super) async fn finish(
        self,
        area_bytes: u64,
    ) -> Result<CapturedShare, Report<RemoteOperationFailure>> {
        let size = self.volume.size();
        let volume =
            self.volume.finish().await.change_context_lazy(|| {
                failure_context(self.domain, "state section staging failed")
            })?;
        Ok(CapturedShare {
            sections: self.sections,
            volume: volume.map(Arc::new),
            room: CaptureRoom {
                sections_bytes: size.volume_bytes,
                largest_copy_bytes: size.largest_file_beside,
                area_bytes,
            },
        })
    }
}

/// A node's complete share of a domain's cut.
pub(super) struct CapturedShare {
    sections: BTreeMap<SectionPath, CapturedSection>,
    /// The file every section lies in. Absent when the share has no section, and when it was only
    /// measured.
    volume: Option<Arc<StagedVolume>>,
    room: CaptureRoom,
}

/// Where the bytes of one captured section lie.
#[derive(Debug, Clone)]
pub(super) struct PlacedSection {
    pub(super) volume: Arc<StagedVolume>,
    pub(super) part: VolumePart,
}

impl CapturedShare {
    /// The files the share took, or would take.
    pub(super) fn room(&self) -> CaptureRoom {
        self.room
    }

    /// Every section of the share, in the order of their paths.
    pub(super) fn inventory(&self) -> Vec<CapturedSectionInventory> {
        let mut inventory = Vec::with_capacity(self.sections.len());
        for (path, section) in &self.sections {
            inventory.push(CapturedSectionInventory {
                path: path.as_str().to_string(),
                length: section.part.length,
                digest: section.part.digest,
                kind: section_kind(section.content)
                    .verified("a share holds only runtime state sections"),
            });
        }
        inventory
    }

    /// Where the section at `path` lies. Absent when the share has no such section, and when it was
    /// only measured.
    pub(super) fn section(&self, path: &SectionPath) -> Option<PlacedSection> {
        let section = self.sections.get(path)?;
        Some(PlacedSection {
            volume: self.volume.clone()?,
            part: section.part,
        })
    }
}
