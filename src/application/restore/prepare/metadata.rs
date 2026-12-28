//! Admission for the archive description and the plans built from it.
//!
//! Layer: control plane.
//! - **Owns.** Measuring metadata before decoding and retaining its preparation reservation.
//! - **Depends on.** The current archive manifest and the bounded executor.
//! - **Must not know.** Native checkpoint encoding, generation publication, or database keys.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{
    cell::Cell,
    io::{self, Read},
};

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_backup::{
    ArchiveReadError, BackupManifest, SectionContent, SectionEntry, SectionReader, SectionVisitor,
    read_archive, read_manifest_header,
};
use nervix_execution::{AdmissionError, Cancellation, Executor, MemoryClass, Reservation};
use nervix_primitives::sync::Arc;

use super::{CancellableRead, RestoreRefusal};
use crate::runtime::StagedArtifact;

/// Owned archive values overlap decoding, native per-entry conversion and resolver scratch,
/// restore-plan copies, and placement descriptions. Plexus additionally overlaps tokens, parser
/// state, semantic Models and transaction-planner copies. Resources, guest saves and Arrow columns stay on
/// disk and do not contribute to this retained-memory admission.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "restore admission charges an archived record sixteen copies of its bytes for \
                  the decoded values and plan copies that overlap it"
    )
)]
const RECORD_WORKING_MULTIPLIER: u64 = 16;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "restore admission charges archived Plexus sixty-four copies of its bytes for \
                  tokens, parser state, Models and planner copies"
    )
)]
const MODEL_WORKING_MULTIPLIER: u64 = 64;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "restore admission reserves two MiB for the conversion state no archived byte \
                  count scales, the headers a checkpoint is written with last among it"
    )
)]
const FIXED_WORKING_BYTES: u64 = 2 * 1024 * 1024;

/// What an archive's description, and everything planned from it, holds of restore metadata for as
/// long as the archive is open.
#[derive(Debug)]
pub(in crate::application::restore) struct DescriptionCharge {
    bytes: u64,
    /// Draws restore metadata from the charge itself, and everything else as the node's executor
    /// does.
    share: Executor,
}

impl DescriptionCharge {
    /// Keeps `charge`, which the description was read under.
    pub(in crate::application::restore) fn new(executor: &Executor, charge: Reservation) -> Self {
        Self {
            bytes: charge.bytes(),
            share: executor
                .allowance_of(charge)
                .verified("the description charge comes from the restore metadata class"),
        }
    }

    /// What the description holds of the class.
    pub(in crate::application::restore) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Room for the at most `bytes` that a conversion keeps from one of its runs for the next, such as
    /// a header that counts what follows it.
    ///
    /// The restore holds this class already, so it takes the room from the working state its
    /// description's charge sets aside rather than wait for more of the class. It converts one
    /// checkpoint at a time, so the room is there.
    pub(in crate::application::restore) async fn late_parts(
        &self,
        bytes: u64,
    ) -> Result<Reservation, Report<AdmissionError>> {
        self.share
            .reserve(MemoryClass::RestoreMetadata, bytes)
            .await
    }
}

pub(super) async fn reserve_metadata(
    executor: &Executor,
    artifact: Arc<StagedArtifact>,
) -> Result<Reservation, Report<RestoreRefusal>> {
    let header_artifact = artifact.clone();
    let header_charge = executor
        .reserve(
            MemoryClass::Bulk,
            executor.limits().snapshot_header_bytes.as_u64(),
        )
        .await
        .change_context(RestoreRefusal::Unreadable)?;
    let manifest_length = executor
        .run_blocking(header_charge, move |_charge, cancellation| {
            let mut file = CancellableRead {
                inner: header_artifact
                    .open_at(0)
                    .change_context(ArchiveReadError::Read)?,
                cancellation,
            };
            read_manifest_header(&mut file).map(|header| header.length())
        })
        .await
        .change_context(RestoreRefusal::Unreadable)?
        .change_context(RestoreRefusal::InvalidArchive)?;
    // Only the bounded, identified manifest header is read before admission. The archive reader
    // subsequently verifies the manifest shape, section identities and every digest.
    let manifest_working = manifest_length
        .checked_mul(RECORD_WORKING_MULTIPLIER)
        .ok_or_else(|| Report::new(RestoreRefusal::MetadataAdmission))?;
    let manifest_working = manifest_working
        .checked_add(FIXED_WORKING_BYTES)
        .ok_or_else(|| Report::new(RestoreRefusal::MetadataAdmission))?;
    let charge = executor
        .reserve(MemoryClass::RestoreMetadata, manifest_working)
        .await
        .change_context(RestoreRefusal::MetadataAdmission)?;
    let bytes = executor
        .run_blocking(charge, move |_charge, cancellation| {
            measured_metadata(&artifact, cancellation)
        })
        .await
        .change_context(RestoreRefusal::Unreadable)?
        .change_context(RestoreRefusal::InvalidArchive)?;
    // The measuring job gave back its charge, so the restore holds nothing of the class while
    // it waits for the description's.
    executor
        .reserve(MemoryClass::RestoreMetadata, bytes)
        .await
        .change_context(RestoreRefusal::MetadataAdmission)
}

fn measured_metadata(
    artifact: &StagedArtifact,
    cancellation: &Cancellation,
) -> Result<u64, Report<ArchiveReadError>> {
    let read = Cell::new(0_u64);
    let file = artifact.open_at(0).change_context(ArchiveReadError::Read)?;
    let reader = MeasuredRead {
        inner: CancellableRead {
            inner: std::io::BufReader::new(file),
            cancellation,
        },
        read: &read,
    };
    let mut visitor = MetadataMeasure {
        read: &read,
        bytes: None,
    };
    read_archive(reader, &mut visitor)?;
    visitor
        .bytes
        .ok_or_else(|| Report::new(ArchiveReadError::MissingManifest))
}

struct MeasuredRead<'a, R> {
    inner: R,
    read: &'a Cell<u64>,
}

impl<R: Read> Read for MeasuredRead<'_, R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let length = self.inner.read(buffer)?;
        let bytes = u64::try_from(length).map_err(io::Error::other)?;
        self.read.set(
            self.read
                .get()
                .checked_add(bytes)
                .ok_or_else(|| io::Error::other("archive length exceeds address space"))?,
        );
        Ok(length)
    }
}

struct MetadataMeasure<'a> {
    read: &'a Cell<u64>,
    bytes: Option<u64>,
}

impl SectionVisitor for MetadataMeasure<'_> {
    fn manifest(&mut self, manifest: &BackupManifest) -> Result<(), Report<ArchiveReadError>> {
        let mut bytes = self
            .read
            .get()
            .checked_mul(RECORD_WORKING_MULTIPLIER)
            .and_then(|bytes| bytes.checked_add(FIXED_WORKING_BYTES));
        for section in &manifest.sections {
            let multiplier = match section.content {
                SectionContent::Record(_) => RECORD_WORKING_MULTIPLIER,
                SectionContent::Plexus => MODEL_WORKING_MULTIPLIER,
                SectionContent::ResourceArchive
                | SectionContent::InferencerTensorValues
                | SectionContent::WasmGuestBlob
                | SectionContent::MaterializedColumns
                | SectionContent::DeduplicatorKeys
                | SectionContent::WindowInputRows
                | SectionContent::WindowArgumentColumns => 0,
            };
            bytes = bytes.and_then(|bytes| {
                section
                    .length
                    .checked_mul(multiplier)
                    .and_then(|working| bytes.checked_add(working))
            });
        }
        self.bytes = Some(bytes.ok_or_else(|| {
            Report::new(io::Error::other(
                "restore metadata working memory exceeds address space",
            ))
            .change_context(ArchiveReadError::Read)
        })?);
        Ok(())
    }

    fn section(
        &mut self,
        _entry: &SectionEntry,
        _content: &mut SectionReader<'_>,
    ) -> Result<(), Report<ArchiveReadError>> {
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
    use crate::runtime::{SealedContainer, WindowConversion};

    /// Whatever a conversion writes last fits into the working state every description's charge sets
    /// aside, and taking it never touches the class.
    #[nervix_primitives::test]
    async fn the_late_parts_of_a_conversion_lie_within_the_descriptions_charge() {
        let executor = Executor::default();
        let charge = executor
            .reserve(MemoryClass::RestoreMetadata, FIXED_WORKING_BYTES)
            .await
            .assured("the smallest description's charge is admitted");
        let description = DescriptionCharge::new(&executor, charge);
        let held = executor.memory(MemoryClass::RestoreMetadata).reserved_bytes;
        for late in [
            SealedContainer::header_bytes(),
            WindowConversion::most_late_bytes(&executor),
        ] {
            let room = description
                .late_parts(late)
                .await
                .assured("the working state has room for what is written last");
            assert_eq!(room.bytes(), late);
        }
        assert_eq!(
            executor.memory(MemoryClass::RestoreMetadata).reserved_bytes,
            held
        );
        drop(description);
        assert_eq!(
            executor.memory(MemoryClass::RestoreMetadata).reserved_bytes,
            0,
            "a closed archive gives back all of its charge"
        );
    }
}
