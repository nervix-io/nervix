//! One file that gathers what an operation captures or receives, part by part. Each part is written
//! once, where its reader finds it later, so nothing copies it into another file again.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Where each part of a volume begins, its length and its digest, the room the file
//!   takes as it grows, and the count of an operation that has no room yet.
//! - **Depends on.** The claim the file takes its room from, the node's file boundary, the executor
//!   that admits its storage jobs, and the chunks the interconnect's streams hand out.
//! - **Must not know.** What a part holds, or what its operation does once the area has no room.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    io::{self, BufWriter, Write},
    os::unix::fs::FileExt as _,
};

use arch_into::ArchInto as _;
/// Non-security BLAKE3: part digests check content; the selected owner scopes it.
use blake3::Hasher;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Cancellation, ChargedBytes, DataKind, Executor, Reservation};
use nervix_primitives::sync::Arc;
use nervix_staging_room::HeldRoom;

use super::{
    SnapshotStaging, SnapshotStagingError, StagedSnapshotWriter, StagingClaim, StagingNeed,
    StagingReservation,
    encoding::{Encoded, EncodingWriter},
    room::{covered_bytes, file_blocks},
    writer::{AdmittedBytes, StagedFile, buffered_from},
};
use crate::node_files::{NodeFile, NodeFileOperation as Op, NodeFileWriter, NodeFiles};

/// Where one part of a volume lies, and the digest of its bytes.
/// Non-security BLAKE3: checks that a part is read back as it was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VolumePart {
    pub(crate) position: u64,
    pub(crate) length: u64,
    pub(crate) digest: [u8; 32],
}

/// A part one encoder wrote, and what the encoder returned.
#[derive(Debug)]
pub(crate) struct EncodedPart<T> {
    pub(crate) part: VolumePart,
    pub(crate) result: T,
}

/// The files an operation writes into its volume and beside it, as large as they came out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VolumeSize {
    /// What the volume's parts take together.
    pub(crate) volume_bytes: u64,
    /// The largest file the operation opened beside the volume. It opens one at a time.
    pub(crate) largest_file_beside: Option<u64>,
}

/// A volume that still grows.
pub(crate) struct StagedVolumeWriter {
    staging: SnapshotStaging,
    /// What the volume, and the files its operation opens beside it, take their room from. Absent
    /// until an operation that was promised nothing takes its first room.
    claim: Option<Arc<StagingClaim>>,
    output: VolumeOutput,
    /// What the complete parts take. The next part begins here.
    written: u64,
    part: OpenPart,
    largest_file_beside: Option<u64>,
}

/// Where a volume's parts go.
enum VolumeOutput {
    /// Nowhere: the operation only learns how large they are.
    Counted,
    /// Into a file that does not exist yet, because nothing was written.
    Unopened,
    File(VolumeFile),
    /// A storage job that never came back took the file with it.
    Lost,
}

/// A volume's file and the claim it grows within.
struct VolumeFile {
    staged: StagedFile,
    claim: Arc<StagingClaim>,
}

/// The part being written behind the complete ones.
/// Non-security BLAKE3: checksums the part as it is written.
#[derive(Default)]
struct OpenPart {
    length: u64,
    hasher: Hasher,
}

impl OpenPart {
    /// Non-security BLAKE3: adds bytes this node writes into its own staging file.
    fn took(&mut self, bytes: &[u8], length: u64) {
        self.hasher.update(bytes);
        self.length = self
            .length
            .checked_add(length)
            .verified("the part's end was checked before its bytes were written");
    }
}

/// A volume's file and part, returned by the storage job that took them, with its outcome.
struct Returned<T> {
    output: VolumeOutput,
    part: OpenPart,
    result: Result<T, Report<SnapshotStagingError>>,
}

impl SnapshotStaging {
    /// Starts a volume whose operation was promised its room beforehand, in `claim`.
    pub(crate) fn volume_in(&self, claim: Arc<StagingClaim>) -> StagedVolumeWriter {
        StagedVolumeWriter::starting(self, Some(claim), VolumeOutput::Unopened)
    }

    /// Starts a volume whose operation takes room as it goes, while the area has it. Once it has
    /// none, a part ends with [`SnapshotStagingError::NoRoomNow`]: an operation that already holds
    /// files never waits for more.
    pub(crate) fn volume(&self) -> StagedVolumeWriter {
        StagedVolumeWriter::starting(self, None, VolumeOutput::Unopened)
    }

    /// Starts a volume that keeps no byte and takes no room, from which an operation learns how
    /// much room it needs.
    pub(crate) fn count_volume(&self) -> StagedVolumeWriter {
        StagedVolumeWriter::starting(self, None, VolumeOutput::Counted)
    }
}

impl StagedVolumeWriter {
    fn starting(
        staging: &SnapshotStaging,
        claim: Option<Arc<StagingClaim>>,
        output: VolumeOutput,
    ) -> Self {
        Self {
            staging: staging.clone(),
            claim,
            output,
            written: 0,
            part: OpenPart::default(),
            largest_file_beside: None,
        }
    }

    /// How large the files of the operation came out so far.
    pub(crate) fn size(&self) -> VolumeSize {
        VolumeSize {
            volume_bytes: self.written,
            largest_file_beside: self.largest_file_beside,
        }
    }

    /// Whether the volume only counts what its operation writes.
    pub(crate) fn only_counts(&self) -> bool {
        match self.output {
            VolumeOutput::Counted => true,
            VolumeOutput::Unopened | VolumeOutput::File(_) | VolumeOutput::Lost => false,
        }
    }

    /// Where the open part ends once it holds `more` bytes.
    fn end_with(&self, more: u64) -> Result<u64, Report<SnapshotStagingError>> {
        let unaddressable = || Report::new(SnapshotStagingError::Unaddressable);
        self.written
            .checked_add(self.part.length)
            .ok_or_else(unaddressable)?
            .checked_add(more)
            .ok_or_else(unaddressable)
    }

    /// The claim the operation's files draw on. One that was promised nothing claims the room of
    /// its `first` file now.
    fn claim(&mut self, first: u64) -> Result<Arc<StagingClaim>, Report<SnapshotStagingError>> {
        if let Some(claim) = &self.claim {
            return Ok(claim.clone());
        }
        let Some(claim) = self.staging.claim_now(StagingNeed::of_file(first))? else {
            return Err(Report::new(SnapshotStagingError::NoRoomNow));
        };
        let claim = Arc::new(claim);
        self.claim = Some(claim.clone());
        Ok(claim)
    }

    /// Makes room for `bytes` more behind what the volume holds, before its operation takes a
    /// memory share or opens a stream for them. It waits only for files that end by themselves, and
    /// ends with [`SnapshotStagingError::NoRoomNow`] if the area cannot promise the room now.
    pub(crate) async fn make_room(
        &mut self,
        bytes: u64,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let end = self.end_with(bytes)?;
        match &self.output {
            VolumeOutput::Counted => Ok(()),
            VolumeOutput::Unopened => {
                let claim = self.claim(end)?;
                let staged = claim.hold_more(end).await?.create().await?;
                self.output = VolumeOutput::File(VolumeFile { staged, claim });
                Ok(())
            }
            VolumeOutput::File(file) => file.claim.grow(&file.staged.room, end).await,
            VolumeOutput::Lost => Err(Report::new(SnapshotStagingError::Execution)),
        }
    }

    /// Takes the room for a volume that ends at `end`, if it is there now, and opens the volume's
    /// file for its first part.
    async fn take_room(&mut self, end: u64) -> Result<(), Report<SnapshotStagingError>> {
        match &self.output {
            VolumeOutput::Counted => Ok(()),
            VolumeOutput::Unopened => {
                let claim = self.claim(end)?;
                let staged = claim.hold_more_now(end)?.create().await?;
                self.output = VolumeOutput::File(VolumeFile { staged, claim });
                Ok(())
            }
            VolumeOutput::File(file) => file.claim.grow_now(&file.staged.room, end),
            VolumeOutput::Lost => Err(Report::new(SnapshotStagingError::Execution)),
        }
    }

    /// The room of one more file of at most `bytes`, which the operation opens beside its volume and
    /// drops before it opens another.
    pub(crate) fn file_beside(
        &mut self,
        bytes: u64,
    ) -> Result<StagingReservation, Report<SnapshotStagingError>> {
        self.largest_file_beside = self.largest_file_beside.max(Some(bytes));
        self.claim(bytes)?.hold_more_now(bytes)
    }

    /// Counts `bytes` for parts whose source the operation could not open, because the file it is
    /// read from had no room. Only a count takes them.
    pub(crate) fn count_unread(&mut self, bytes: u64) -> Result<(), Report<SnapshotStagingError>> {
        self.written = self.end_with(bytes)?;
        Ok(())
    }

    /// Writes already-admitted `bytes` behind what the open part holds. The step takes no charge
    /// beside what already pays for them, so it never waits for memory while it holds them.
    ///
    /// A step that fails abandons the open part: the next one is written over it.
    pub(crate) async fn extend(
        &mut self,
        bytes: impl AdmittedBytes,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let length: u64 = bytes.as_ref().len().arch_into();
        if length == 0 {
            return Ok(());
        }
        let position = self.end_with(0)?;
        let end = self.end_with(length)?;
        let part = std::mem::take(&mut self.part);
        self.take_room(end).await?;
        let charge = self.staging.executor.charge_nothing(DataKind::Source);
        self.run(charge, part, move |output, part, files, cancellation| {
            cancellation
                .check()
                .change_context(SnapshotStagingError::Cancelled)?;
            if let VolumeOutput::File(file) = output {
                let file = file.staged.file.as_file();
                files
                    .attempt(NodeFile::StagedArtifact, Op::Write, || {
                        file.write_all_at(bytes.as_ref(), position)
                    })
                    .map_err(Report::new)
                    .change_context(SnapshotStagingError::Write)?;
            }
            part.took(bytes.as_ref(), length);
            Ok(())
        })
        .await
    }

    /// Completes the open part.
    /// Non-security BLAKE3: seals the part with the checksum of what was written.
    pub(crate) fn close_part(&mut self) -> VolumePart {
        let part = std::mem::take(&mut self.part);
        let position = self.written;
        self.written = position
            .checked_add(part.length)
            .verified("the part's end was checked before its bytes were written");
        VolumePart {
            position,
            length: part.length,
            digest: *part.hasher.finalize().as_bytes(),
        }
    }

    /// Writes already-admitted `bytes` as one part.
    pub(crate) async fn append(
        &mut self,
        bytes: impl AdmittedBytes,
    ) -> Result<VolumePart, Report<SnapshotStagingError>> {
        self.extend(bytes).await?;
        Ok(self.close_part())
    }

    /// Reads a completed part without opening another file or changing the write position.
    pub(crate) async fn read_part(
        &mut self,
        part: VolumePart,
        executor: &Executor,
    ) -> Result<ChargedBytes, Report<SnapshotStagingError>> {
        let end = part.position.checked_add(part.length);
        if !end.is_some_and(|end| end <= self.written) {
            return Err(Report::new(SnapshotStagingError::Unaddressable));
        }
        let length =
            usize::try_from(part.length).change_context(SnapshotStagingError::Unaddressable)?;
        let kind = executor.working_data_kind(DataKind::Source);
        let charge = executor
            .reserve(kind, part.length)
            .await
            .change_context(SnapshotStagingError::Admission)?;
        let open = std::mem::take(&mut self.part);
        self.run(
            executor.charge_nothing(kind),
            open,
            move |output, _, files, cancellation| {
                cancellation
                    .check()
                    .change_context(SnapshotStagingError::Cancelled)?;
                let VolumeOutput::File(file) = output else {
                    return Err(Report::new(SnapshotStagingError::Execution));
                };
                let mut bytes = vec![0_u8; length];
                files
                    .attempt(NodeFile::StagedArtifact, Op::Read, || {
                        file.staged
                            .file
                            .as_file()
                            .read_exact_at(&mut bytes, part.position)
                    })
                    .map_err(Report::new)
                    .change_context(SnapshotStagingError::Read)?;
                Ok(ChargedBytes::from_owned(bytes, charge))
            },
        )
        .await
    }

    /// Encodes the rest of a part, of at most `maximum` bytes, in one admitted storage job, and
    /// completes the part. The supplied reservation and anything the encoder retains stay owned by
    /// the job until the bytes are written. The file takes more room as they reach it, so an
    /// encoder whose length is known only at its end asks for no more than it writes.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller encodes through a bounded cancellable writer \
                                   inside the admitted storage job while retaining its memory \
                                   reservation")
    )]
    pub(crate) async fn encode<T: Send + 'static>(
        &mut self,
        maximum: u64,
        charge: Reservation,
        encode: impl FnOnce(&mut dyn Write, &Cancellation) -> Result<T, Report<SnapshotStagingError>>
        + Send
        + 'static,
    ) -> Result<EncodedPart<T>, Report<SnapshotStagingError>> {
        let position = self.end_with(0)?;
        let part = std::mem::take(&mut self.part);
        self.take_room(position).await?;
        let buffer_bytes = StagedSnapshotWriter::encoding_buffer_bytes(&self.staging.executor);
        let result = self
            .run(charge, part, move |output, part, files, cancellation| {
                let encoded = match output {
                    VolumeOutput::File(VolumeFile { staged, claim }) => {
                        let mut growing = GrowingFile {
                            file: buffered_from(&mut staged.file, files, position, buffer_bytes)?,
                            room: &staged.room,
                            claim,
                            position,
                            covered: covered_bytes(position),
                            refused: None,
                        };
                        let encoded = EncodingWriter::new(
                            &mut growing,
                            unit_of(buffer_bytes),
                            Some(&mut part.hasher),
                            maximum,
                            cancellation,
                        )
                        .run(encode);
                        // An encoder reports only that its writer failed. Whether the area had no
                        // room decides what the operation does next.
                        if let Some(refused) = growing.refused {
                            return Err(refused);
                        }
                        encoded?
                    }
                    VolumeOutput::Counted => EncodingWriter::new(
                        &mut io::sink(),
                        unit_of(buffer_bytes),
                        Some(&mut part.hasher),
                        maximum,
                        cancellation,
                    )
                    .run(encode)?,
                    VolumeOutput::Unopened | VolumeOutput::Lost => {
                        return Err(Report::new(SnapshotStagingError::Execution));
                    }
                };
                let Encoded { length, result } = encoded;
                part.length = part
                    .length
                    .checked_add(length)
                    .ok_or_else(|| Report::new(SnapshotStagingError::Unaddressable))?;
                Ok(result)
            })
            .await?;
        Ok(EncodedPart {
            part: self.close_part(),
            result,
        })
    }

    /// Runs one storage job on the volume and its open `part` under `charge`, and takes both back
    /// from it. The part a failed job was writing is abandoned.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "each caller runs one bounded cancellable step of its own \
                                   volume in the admitted storage job")
    )]
    async fn run<T: Send + 'static>(
        &mut self,
        charge: Reservation,
        mut part: OpenPart,
        step: impl FnOnce(
            &mut VolumeOutput,
            &mut OpenPart,
            &NodeFiles,
            &Cancellation,
        ) -> Result<T, Report<SnapshotStagingError>>
        + Send
        + 'static,
    ) -> Result<T, Report<SnapshotStagingError>> {
        let mut output = std::mem::replace(&mut self.output, VolumeOutput::Lost);
        let files = self.staging.files.clone();
        let returned = self
            .staging
            .executor
            .run_blocking(charge, move |_charge, cancellation| {
                let result = step(&mut output, &mut part, &files, cancellation);
                Returned {
                    output,
                    part,
                    result,
                }
            })
            .await
            .change_context(SnapshotStagingError::Execution)?;
        self.output = returned.output;
        let result = returned.result?;
        self.part = returned.part;
        Ok(result)
    }

    /// Synchronizes the complete volume and gives back the room it did not need. Nothing is left of
    /// a volume without a part, or of a count.
    pub(crate) async fn finish(self) -> Result<Option<StagedVolume>, Report<SnapshotStagingError>> {
        let staged = match self.output {
            VolumeOutput::Counted | VolumeOutput::Unopened => return Ok(None),
            VolumeOutput::File(file) => file.staged,
            VolumeOutput::Lost => return Err(Report::new(SnapshotStagingError::Execution)),
        };
        let length = self.written;
        let files = self.staging.files.clone();
        let staged = self
            .staging
            .executor
            .run_blocking(
                self.staging.executor.charge_nothing(DataKind::Source),
                move |_charge, cancellation| {
                    cancellation
                        .check()
                        .change_context(SnapshotStagingError::Cancelled)?;
                    let file = staged.file.as_file();
                    // An abandoned part may lie behind the last one.
                    files
                        .attempt(NodeFile::StagedArtifact, Op::Write, || file.set_len(length))
                        .map_err(Report::new)
                        .change_context(SnapshotStagingError::Write)?;
                    files
                        .attempt(NodeFile::StagedArtifact, Op::Sync, || file.sync_all())
                        .map_err(Report::new)
                        .change_context(SnapshotStagingError::Write)?;
                    staged.room.shrink_to(file_blocks(length));
                    Ok::<_, Report<SnapshotStagingError>>(staged)
                },
            )
            .await
            .change_context(SnapshotStagingError::Execution)??;
        Ok(Some(StagedVolume {
            files: self.staging.files,
            staged,
        }))
    }
}

fn unit_of(buffer_bytes: u64) -> usize {
    usize::try_from(buffer_bytes).assured("the validated bulk chunk fits the node address width")
}

/// A volume's file behind one encoder, which takes more of its claim's room as bytes reach it.
struct GrowingFile<'a> {
    file: BufWriter<NodeFileWriter<&'a mut std::fs::File>>,
    room: &'a HeldRoom,
    claim: &'a StagingClaim,
    /// Where the next byte goes.
    position: u64,
    /// Where the blocks end that the file is known to have.
    covered: u64,
    /// Why the area gave no more room, once it did not.
    refused: Option<Report<SnapshotStagingError>>,
}

impl Write for GrowingFile<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let length: u64 = bytes.len().arch_into();
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(|| io::Error::other("the staging volume exceeds the address space"))?;
        if end > self.covered {
            if let Err(refused) = self.claim.grow_now(self.room, end) {
                self.refused = Some(refused);
                return Err(io::Error::other(SnapshotStagingError::NoRoomNow));
            }
            self.covered = covered_bytes(end);
        }
        self.file.write_all(bytes)?;
        self.position = end;
        Ok(bytes.len())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the admitted file writer flushes its fixed-size buffer in its blocking call"
        )
    )]
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

/// A complete volume. It keeps its file and the file's room until its last holder drops it.
#[derive(Debug)]
pub(crate) struct StagedVolume {
    files: NodeFiles,
    staged: StagedFile,
}

impl StagedVolume {
    /// Reads as many bytes as `into` holds from `position` on, in the caller's storage job. The
    /// read moves no file position, so any number of readers share the volume's one open file.
    pub(super) fn read_at(
        &self,
        position: u64,
        into: &mut [u8],
    ) -> Result<(), Report<SnapshotStagingError>> {
        self.files
            .attempt(NodeFile::StagedArtifact, Op::Read, || {
                self.staged.file.as_file().read_exact_at(into, position)
            })
            .map_err(Report::new)
            .change_context(SnapshotStagingError::Read)
    }

    #[cfg(test)]
    pub(super) fn path(&self) -> &std::path::Path {
        self.staged.file.path()
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_execution::{ChargedBytes, Executor};

    use super::*;
    use crate::runtime::snapshot_staging::test_area::{HELD_BACK, PROGRESS, TestArea, charged};

    const MIB: usize = 1024 * 1024;

    fn bytes_of(length: usize) -> u64 {
        length.arch_into()
    }

    async fn encoding_charge(executor: &Executor) -> Reservation {
        executor
            .reserve(
                DataKind::Source,
                StagedSnapshotWriter::encoding_buffer_bytes(executor),
            )
            .await
            .assured("an untouched class grants the encoding buffer")
    }

    /// Encodes `length` bytes of `value` as one part, in pieces no buffer holds whole.
    async fn encoded(
        volume: &mut StagedVolumeWriter,
        executor: &Executor,
        value: u8,
        length: usize,
    ) -> Result<EncodedPart<usize>, Report<SnapshotStagingError>> {
        let charge = encoding_charge(executor).await;
        volume
            .encode(u64::MAX, charge, move |output, _| {
                let piece = vec![value; 100 * 1024];
                let mut left = length;
                while left > 0 {
                    let written = left.min(piece.len());
                    output
                        .write_all(&piece[..written])
                        .change_context(SnapshotStagingError::Encode)?;
                    left -= written;
                }
                Ok(length)
            })
            .await
    }

    fn part_of(position: usize, bytes: &[u8]) -> VolumePart {
        VolumePart {
            position: position.arch_into(),
            length: bytes.len().arch_into(),
            digest: *blake3::hash(bytes).as_bytes(),
        }
    }

    fn no_room_now(refused: &Report<SnapshotStagingError>) -> bool {
        matches!(refused.current_context(), SnapshotStagingError::NoRoomNow)
    }

    /// Admitted chunks, a part of several chunks and an encoded part lie one behind the other in one
    /// file, each with the place, length and digest of its own bytes.
    #[nervix_primitives::test]
    async fn a_volume_holds_each_part_where_it_says() {
        let area = TestArea::with_mebibytes(4);
        let mut volume = area.staging.volume();
        assert_eq!(area.files(), 0, "a volume without a part has no file");

        let first = volume
            .append(charged(&area.executor, b"first".to_vec()).await)
            .await
            .assured("the first part is written");
        for chunk in [b"se".to_vec(), Vec::new(), b"cond".to_vec()] {
            volume
                .extend(charged(&area.executor, chunk).await)
                .await
                .assured("the second part goes on");
        }
        let second = volume.close_part();
        let third = encoded(&mut volume, &area.executor, 7, 250 * 1024)
            .await
            .assured("the third part is encoded");
        assert_eq!(area.files(), 1, "one file holds every part");

        let encoded_bytes = vec![7_u8; 250 * 1024];
        assert_eq!(first, part_of(0, b"first"));
        assert_eq!(second, part_of(5, b"second"));
        assert_eq!(third.part, part_of(11, &encoded_bytes));
        assert_eq!(third.result, 250 * 1024);
        let volume = volume
            .finish()
            .await
            .assured("the volume completes")
            .assured("a volume with parts has a file");
        let mut expected = b"firstsecond".to_vec();
        expected.extend_from_slice(&encoded_bytes);
        assert_eq!(
            std::fs::read(volume.path()).assured("the volume reads"),
            expected
        );
        let mut read = vec![0_u8; 6];
        volume
            .read_at(second.position, &mut read)
            .assured("a part is read where it says it lies");
        assert_eq!(read, b"second");
        assert_eq!(area.executor.data_memory().total_bytes, 0);
        drop(volume);
        assert_eq!(area.files(), 0);
        assert!(area.has_room_for(4), "the volume gave back all its room");
    }

    /// A volume takes room as its bytes arrive, also in the middle of one encoded part, and keeps
    /// exactly what its parts need.
    #[nervix_primitives::test]
    async fn a_volume_takes_only_the_room_its_parts_need() {
        let area = TestArea::with_mebibytes(5);
        let mut volume = area.staging.volume();
        volume
            .append(charged(&area.executor, vec![1_u8; 10]).await)
            .await
            .assured("the first part is written");
        assert!(area.has_room_for(4), "a small part takes one block");
        assert!(!area.has_room_for(5));
        encoded(&mut volume, &area.executor, 2, 2 * MIB)
            .await
            .assured("the area has room for the second part");
        assert!(
            area.has_room_for(2),
            "both parts together take three blocks"
        );
        assert!(!area.has_room_for(3));
        let volume = volume
            .finish()
            .await
            .assured("the volume completes")
            .assured("a volume with parts has a file");
        let kept = std::fs::metadata(volume.path()).assured("a complete volume has a file");
        assert_eq!(kept.len(), bytes_of(2 * MIB + 10));
        assert!(area.has_room_for(2));
        assert!(!area.has_room_for(3));
    }

    /// Once the area has no more room, the part that needed it ends typed, whether it was admitted
    /// or being encoded. Nobody waits, and dropping the volume gives everything back.
    #[nervix_primitives::test]
    async fn a_part_without_room_ends_and_its_operation_gives_everything_back() {
        let area = TestArea::with_mebibytes(3);
        let held = area
            .staging
            .reserve_now(bytes_of(MIB))
            .assured("one block is a possible size")
            .assured("the area is empty");
        let mut volume = area.staging.volume();
        encoded(&mut volume, &area.executor, 1, MIB)
            .await
            .assured("two blocks are free");

        let refused = encoded(&mut volume, &area.executor, 2, MIB + 1)
            .await
            .expect_err("the part passes the last free block");
        assert!(no_room_now(&refused), "{refused:?}");
        assert!(SnapshotStagingError::no_room_now_beneath(
            &refused.change_context(SnapshotStagingError::Write)
        ));
        // What the refused part wrote is no part of the volume.
        let kept = volume
            .append(charged(&area.executor, b"kept".to_vec()).await)
            .await
            .assured("the second block still has room");
        assert_eq!(kept, part_of(MIB, b"kept"));
        let refused = volume
            .append(charged(&area.executor, vec![3_u8; MIB]).await)
            .await
            .expect_err("the admitted part passes the last free block");
        assert!(no_room_now(&refused), "{refused:?}");
        let refused = volume
            .file_beside(1)
            .expect_err("a file beside the volume needs a block of its own");
        assert!(no_room_now(&refused), "{refused:?}");

        drop(volume);
        assert_eq!(area.files(), 0);
        assert!(area.has_room_for(2));
        drop(held);
        assert!(area.has_room_for(3));
        assert_eq!(area.executor.data_memory().total_bytes, 0);
    }

    /// A part that could not be written whole leaves no trace, even when the volume ends shorter
    /// than that part once was.
    #[nervix_primitives::test]
    async fn an_abandoned_part_is_written_over() {
        let area = TestArea::with_mebibytes(2);
        let mut volume = area.staging.volume();
        volume
            .append(charged(&area.executor, b"kept".to_vec()).await)
            .await
            .assured("the first part is written");
        let charge = encoding_charge(&area.executor).await;
        let refused = volume
            .encode(200 * 1024, charge, |output, _| {
                output
                    .write_all(&vec![7_u8; 150 * 1024])
                    .change_context(SnapshotStagingError::Encode)?;
                output
                    .write_all(&vec![7_u8; 60 * 1024])
                    .change_context(SnapshotStagingError::Encode)
            })
            .await
            .expect_err("the part passes its own bound");
        assert!(matches!(
            refused.current_context(),
            SnapshotStagingError::Encode
        ));
        let again = volume
            .append(charged(&area.executor, b"again".to_vec()).await)
            .await
            .assured("the next part takes the abandoned one's place");
        assert_eq!(again, part_of(4, b"again"));
        let volume = volume
            .finish()
            .await
            .assured("the volume completes")
            .assured("a volume with parts has a file");
        assert_eq!(
            std::fs::read(volume.path()).assured("the volume reads"),
            b"keptagain"
        );
    }

    /// A count describes the same parts as the volume it stands for, and the room both of its files
    /// need, although it keeps no byte and takes no room.
    #[nervix_primitives::test]
    async fn a_count_describes_the_volume_it_stands_for() {
        async fn write(volume: &mut StagedVolumeWriter, executor: &Executor) -> [VolumePart; 3] {
            let first = volume
                .append(charged(executor, vec![1_u8; 70 * 1024]).await)
                .await
                .assured("the first part is taken");
            let second = encoded(volume, executor, 2, MIB)
                .await
                .assured("the second part is taken");
            let third = volume
                .append(charged(executor, b"third".to_vec()).await)
                .await
                .assured("the third part is taken");
            [first, second.part, third]
        }

        let area = TestArea::with_mebibytes(4);
        let mut counted = area.staging.count_volume();
        assert!(counted.only_counts());
        let expected = write(&mut counted, &area.executor).await;
        assert_eq!(area.files(), 0, "a count leaves no file");
        assert!(area.has_room_for(4), "a count takes no room");
        let beside = counted
            .file_beside(bytes_of(MIB + 1))
            .assured("the file a count reads from is a real one");
        assert!(area.has_room_for(2) && !area.has_room_for(3));
        drop(beside);
        let size = counted.size();
        assert_eq!(size.volume_bytes, bytes_of(MIB + 70 * 1024 + 5));
        assert_eq!(size.largest_file_beside, Some(bytes_of(MIB + 1)));
        assert!(
            counted
                .finish()
                .await
                .assured("a count completes")
                .is_none()
        );

        let needed =
            StagingNeed::of_file(size.volume_bytes).and(StagingNeed::of_file(bytes_of(MIB + 1)));
        assert_eq!(needed.mebibytes(), 4);
        let claim = area
            .staging
            .claim_now(needed)
            .assured("the counted room is a possible size")
            .assured("the area is empty");
        let mut volume = area.staging.volume_in(Arc::new(claim));
        assert_eq!(write(&mut volume, &area.executor).await, expected);
        assert_eq!(volume.size().volume_bytes, size.volume_bytes);
        let beside = volume.file_beside(bytes_of(MIB + 1));
        assert!(
            beside.is_ok(),
            "the counted room covers the file beside the volume"
        );
    }

    /// An operation makes room for what it is about to receive before it opens a stream. It waits
    /// for files that borrowed its room and end by themselves, and then never waits for room again.
    #[nervix_primitives::test]
    async fn room_made_beforehand_waits_only_for_files_that_borrowed_it() {
        let area = TestArea::with_mebibytes(3);
        let claim = area
            .staging
            .claim_now(StagingNeed::of_file(bytes_of(3 * MIB)))
            .assured("the whole area is a possible size")
            .assured("the area is empty");
        let mut volume = area.staging.volume_in(Arc::new(claim));
        let borrowed = area
            .staging
            .stage(bytes_of(2 * MIB))
            .await
            .assured("promised room is lent to a file that ends by itself");
        {
            let mut made = std::pin::pin!(volume.make_room(bytes_of(2 * MIB)));
            assert!(
                nervix_primitives::time::timeout(HELD_BACK, made.as_mut())
                    .await
                    .is_err(),
                "the borrowed room is not there yet"
            );
            drop(borrowed);
            nervix_primitives::time::timeout(PROGRESS, made)
                .await
                .assured("the wait ends once the borrower is gone")
                .assured("the claim covers the room");
        }
        assert!(
            !area.has_room_for(2),
            "the volume holds two of three blocks"
        );
        let bytes: ChargedBytes = charged(&area.executor, vec![4_u8; 2 * MIB]).await;
        let part = volume
            .append(bytes)
            .await
            .assured("the room was made beforehand");
        assert_eq!(part.length, bytes_of(2 * MIB));

        volume
            .make_room(bytes_of(MIB))
            .await
            .assured("the claim's last block is free");
        let refused = volume
            .make_room(bytes_of(MIB + 1))
            .await
            .expect_err("the area has no fourth block to promise");
        assert!(no_room_now(&refused), "{refused:?}");
    }
}
