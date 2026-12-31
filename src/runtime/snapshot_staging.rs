//! The bounded on-disk staging area a sealed snapshot is received into before it is opened, and
//! an artifact the node assembles, such as a backup archive, is written into before it is served.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The staging area and its quota, the temporary files transfers and artifacts are
//!   written into, the length and digest check that accepts one, and the bounded sequential reads
//!   that open it afterwards.
//! - **Depends on.** The staging room, which decides who is given room next, the executor that
//!   admits filesystem work and charges its buffers, and the directory the node stages into.
//! - **Must not know.** What a snapshot or an artifact contains, which state it belongs to, or how
//!   its bytes arrived.
//!
//! A transfer larger than the node's transfer-memory budget is normal: the bytes land on disk as
//! they arrive and are read back one bounded section at a time, so no step of a transfer holds a
//! whole snapshot in memory.
//!
//! A full area makes its users wait. Whoever needs room asks for all of it at once, while it holds
//! no staging room, no memory share and no stream to another node, so nothing that holds room
//! waits for it. Only a file larger than the whole area is refused, because no wait could end.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

mod assembly;
mod encoding;
#[cfg(all(test, feature = "testing"))]
mod fault_tests;
mod mapped;
mod ordered;
mod piece;
mod room;
#[cfg(test)]
mod test_area;
mod volume;
mod writer;

use std::{
    io::{Read as _, Seek as _, SeekFrom, Write as _},
    path::PathBuf,
};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{BudgetedBuffer, ChargedBytes, DataKind, Executor};
use nervix_staging_room::{HeldRoom, KeptRoom, StagingRoom};
use thiserror::Error;

pub(in crate::runtime) use self::mapped::MappedArtifact;
#[cfg(test)]
pub(crate) use self::test_area::written_in_order;
use self::writer::{StagedFile, StagedFileOutput};
pub(crate) use self::{
    assembly::{StagedAssembly, StagedAssemblyBuilder, StagedAssemblyReader},
    ordered::{
        InOrder, LaidOutCheckpoint, LateParts, LatePartsOutput, MeasuredOutput, Measuring,
        OrderedOutput,
    },
    piece::PieceOutput,
    room::{StagingAttempt, StagingClaim, StagingNeed, StagingReservation},
    volume::{EncodedPart, StagedVolume, StagedVolumeWriter, VolumePart},
    writer::{
        CountedOutput, EncodingDestination, StagedDestination, StagedSlot, StagedSnapshotWriter,
    },
};
use crate::node_files::{NodeFile, NodeFileOperation as Op, NodeFileReader, NodeFiles};

/// Why a snapshot or an artifact could not be staged or read back.
#[derive(Debug, Error)]
pub(crate) enum SnapshotStagingError {
    #[error("the node has no bulk capacity to stage this snapshot")]
    Admission,
    #[error("staging this snapshot could not be admitted for execution")]
    Execution,
    #[error("failed to encode the staged artifact")]
    Encode,
    #[error("the staging area was cancelled before the snapshot was complete")]
    Cancelled,
    #[error("failed to create a staging file for the snapshot")]
    Create,
    #[error("failed to write the staged snapshot")]
    Write,
    #[error("failed to read the staged snapshot")]
    Read,
    #[error(
        "the staged artifact window at {position} with {length} bytes exceeds its \
         {artifact_length} bytes or the transfer bound"
    )]
    Window {
        position: u64,
        length: u64,
        artifact_length: u64,
    },
    #[error("{actual} staged bytes exceed the whole node staging quota of {limit} bytes")]
    QuotaExceeded { actual: u64, limit: u64 },
    #[error(
        "the files of one operation need {needed} MiB of the node's staging area, which is {area} \
         MiB in all"
    )]
    OperationTooLarge { needed: u64, area: u64 },
    #[error("{requested} staged bytes exceed the {left} MiB left of the operation's own room")]
    BeyondClaim { requested: u64, left: u64 },
    #[error("the staging area has no room now for what its operation writes next")]
    NoRoomNow,
    #[error("the staged artifact is longer than any file can be")]
    Unaddressable,
    #[error("the staged snapshot is {actual} bytes where {declared} were declared")]
    LengthMismatch { actual: u64, declared: u64 },
    #[error("the staged snapshot does not match the digest its source declared")]
    DigestMismatch,
    #[error("an output written again does not hold the bytes it held before")]
    Unrepeatable,
}

impl SnapshotStagingError {
    /// Whether `failure` came from an area that had no room for what an operation wrote next. The
    /// operation gives back all it holds, and runs again once its whole need was promised.
    pub(crate) fn no_room_now_beneath<C>(failure: &Report<C>) -> bool {
        failure
            .frames()
            .any(|frame| matches!(frame.downcast_ref::<Self>(), Some(Self::NoRoomNow)))
    }
}

/// The disk a node will hold incomplete snapshot transfers on at one time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct SnapshotStagingLimits {
    /// The staging bytes every concurrent transfer shares; one snapshot may take all of it.
    pub(in crate::runtime) staging_bytes: u64,
}

impl Default for SnapshotStagingLimits {
    /// 128 GiB of node staging quota, matching the bulk storage bound the interconnection settings
    /// declare.
    fn default() -> Self {
        Self {
            staging_bytes: nervix_models::DataPlaneSettings::default().snapshot_staging_bytes(),
        }
    }
}

/// The node's staging area: one directory and the quota every file in it shares.
#[derive(Debug, Clone)]
pub(crate) struct SnapshotStaging {
    root: PathBuf,
    executor: Executor,
    limits: SnapshotStagingLimits,
    /// The area's room, in blocks.
    room: StagingRoom,
    /// The node's handle on its own files, which every staging file operation runs through.
    files: NodeFiles,
}

impl SnapshotStaging {
    /// A staging area no node owns, as a unit test builds one: a fault of its storage keeps its
    /// ordinary error.
    #[cfg(test)]
    pub(in crate::runtime) fn new(
        root: PathBuf,
        executor: Executor,
        limits: SnapshotStagingLimits,
    ) -> Self {
        Self::new_for_node(root, executor, limits, NodeFiles::unowned())
    }

    /// The staging area of a node, whose storage faults reach the node's owner through `files`.
    pub(in crate::runtime) fn new_for_node(
        root: PathBuf,
        executor: Executor,
        limits: SnapshotStagingLimits,
        files: NodeFiles,
    ) -> Self {
        Self {
            root,
            executor,
            limits,
            room: StagingRoom::new(room::area_blocks(limits.staging_bytes)),
            files,
        }
    }

    /// Waits for the room of a snapshot or artifact of at most `length` bytes, as
    /// [`Self::reserve`] does, and opens the file it lands in.
    #[cfg(test)]
    pub(crate) async fn stage(
        &self,
        length: u64,
    ) -> Result<StagedSnapshotWriter, Report<SnapshotStagingError>> {
        self.reserve(length).await?.open().await
    }

    /// A writer that keeps no byte and takes no room: an operation that assembles its output into it
    /// learns how much room the same output needs as a file.
    pub(crate) fn count(&self) -> StagedSnapshotWriter<CountedOutput> {
        StagedSnapshotWriter::writing_to(CountedOutput::new(self.executor.clone()))
    }

    /// Opens the staging file at most `length` bytes land in, holding `room` for as long as they
    /// exist.
    async fn open(
        &self,
        length: u64,
        room: HeldRoom,
    ) -> Result<StagedFileOutput, Report<SnapshotStagingError>> {
        let staged = self.create(room).await?;
        Ok(StagedFileOutput::new(
            staged,
            length,
            self.executor.clone(),
            self.files.clone(),
        ))
    }

    /// Creates an empty staging file that holds `room` for as long as it exists.
    async fn create(&self, room: HeldRoom) -> Result<StagedFile, Report<SnapshotStagingError>> {
        let root = self.root.clone();
        let files = self.files.clone();
        self.executor
            .run_blocking(
                self.executor.charge_nothing(DataKind::Source),
                move |_charge, cancellation| {
                    if cancellation.is_cancelled() {
                        return Err(Report::new(SnapshotStagingError::Cancelled));
                    }
                    files
                        .attempt(NodeFile::StagingDirectory, Op::Create, || {
                            std::fs::create_dir_all(&root)
                        })
                        .map_err(Report::new)
                        .change_context(SnapshotStagingError::Create)?;
                    let file = files
                        .attempt(NodeFile::StagedArtifact, Op::Create, || {
                            tempfile::NamedTempFile::new_in(&root)
                        })
                        .map_err(Report::new)
                        .change_context(SnapshotStagingError::Create)?;
                    Ok(StagedFile { file, room })
                },
            )
            .await
            .change_context(SnapshotStagingError::Execution)?
    }
}

/// One complete artifact this node assembled, held on disk under the staging quota until it is
/// dropped, and read back by any number of independent readers.
#[derive(Debug)]
pub(crate) struct StagedArtifact {
    length: u64,
    digest: [u8; 32],
    executor: Executor,
    files: NodeFiles,
    /// The file and its room, which is held for as long as the artifact exists.
    staged: StagedFile,
}

impl StagedArtifact {
    fn new(
        staged: StagedFile,
        length: u64,
        digest: [u8; 32],
        executor: Executor,
        files: NodeFiles,
    ) -> Self {
        Self {
            length,
            digest,
            executor,
            files,
            staged,
        }
    }

    /// Keeps `copy`, which owns this artifact, only while nobody needs the artifact's room: a
    /// request that would otherwise wait takes the copy away, the one kept longest first.
    pub(in crate::runtime) fn keep<T: Clone + Send + 'static>(&self, copy: T) -> KeptRoom<T> {
        KeptRoom::keep(copy, &self.staged.room)
    }

    /// The artifact's exact size.
    pub(crate) fn length(&self) -> u64 {
        self.length
    }

    /// The BLAKE3 digest of the artifact's bytes.
    pub(crate) fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// The file the artifact is staged in. A reader opens it through [`Self::open_at`], and only
    /// another owner of the node's files, such as the resource store installing a restored version
    /// from one section, reads it by path, so a fault of the staging disk always reaches the
    /// node's owner.
    pub(crate) fn path(&self) -> &std::path::Path {
        self.staged.file.path()
    }

    /// Open a reader of its own over the artifact, from its first byte.
    pub(crate) async fn open_reader(
        &self,
    ) -> Result<StagedArtifactReader, Report<SnapshotStagingError>> {
        self.open_reader_with(&self.executor).await
    }

    /// Open a reader of its own over the artifact, from its first byte, whose chunks are charged
    /// through `executor`, which may draw from its caller's allowance.
    pub(crate) async fn open_reader_with(
        &self,
        executor: &Executor,
    ) -> Result<StagedArtifactReader, Report<SnapshotStagingError>> {
        // Opening the file allocates nothing the job could be charged for.
        let reservation = executor.charge_nothing(DataKind::Source);
        let path = self.path().to_path_buf();
        let files = self.files.clone();
        let file = executor
            .run_blocking(reservation, move |_charge, cancellation| {
                if cancellation.is_cancelled() {
                    return Err(Report::new(SnapshotStagingError::Cancelled));
                }
                files
                    .attempt(NodeFile::StagedArtifact, Op::Open, || {
                        std::fs::File::open(&path)
                    })
                    .map_err(Report::new)
                    .change_context(SnapshotStagingError::Read)
            })
            .await
            .change_context(SnapshotStagingError::Execution)??;
        Ok(StagedArtifactReader {
            file: Some(self.files.reader(NodeFile::StagedArtifact, file)),
            remaining: self.length,
            executor: executor.clone(),
        })
    }
}

/// One sequential reader over a staged artifact.
pub(crate) struct StagedArtifactReader {
    file: Option<NodeFileReader<std::fs::File>>,
    remaining: u64,
    executor: Executor,
}

/// One file that finished an artifact read, returned with what it produced.
struct ArtifactRead {
    file: NodeFileReader<std::fs::File>,
    result: Result<ChargedBytes, Report<SnapshotStagingError>>,
}

impl StagedArtifactReader {
    #[cfg(test)]
    pub(in crate::runtime) fn remaining(&self) -> u64 {
        self.remaining
    }

    /// Read exactly one bounded section, refusing a truncated artifact before allocation.
    #[cfg(test)]
    pub(in crate::runtime) async fn read(
        &mut self,
        length: u64,
    ) -> Result<ChargedBytes, Report<SnapshotStagingError>> {
        if length > self.remaining {
            return Err(Report::new(SnapshotStagingError::LengthMismatch {
                actual: self.remaining,
                declared: length,
            }));
        }
        if length == 0 {
            return self
                .executor
                .charge_owned(DataKind::Source, Vec::new())
                .await
                .change_context(SnapshotStagingError::Admission);
        }
        self.next_chunk(length).await?.ok_or_else(|| {
            Report::new(SnapshotStagingError::LengthMismatch {
                actual: 0,
                declared: length,
            })
        })
    }

    /// Read the next chunk of at most `limit` bytes. Its Data charge follows the returned chunk.
    #[cfg(test)]
    pub(crate) async fn next_chunk(
        &mut self,
        limit: u64,
    ) -> Result<Option<ChargedBytes>, Report<SnapshotStagingError>> {
        self.next_chunk_for(limit, self.executor.working_data_kind(DataKind::Source))
            .await
    }

    pub(crate) async fn next_chunk_for(
        &mut self,
        limit: u64,
        kind: DataKind,
    ) -> Result<Option<ChargedBytes>, Report<SnapshotStagingError>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let length = self.remaining.min(limit.max(1));
        let reservation = self
            .executor
            .reserve(kind, length)
            .await
            .change_context(SnapshotStagingError::Admission)?;
        let file = self
            .file
            .take()
            .assured("an artifact reader holds its file between completed storage jobs");
        let read = self
            .executor
            .run_blocking(reservation, move |charge, cancellation| {
                let mut file = file;
                let result = if cancellation.is_cancelled() {
                    Err(Report::new(SnapshotStagingError::Cancelled))
                } else {
                    read_artifact_chunk(&mut file, charge, length)
                };
                ArtifactRead { file, result }
            })
            .await
            .change_context(SnapshotStagingError::Execution)?;
        self.file = Some(read.file);
        let bytes = read.result?;
        self.remaining = self
            .remaining
            .checked_sub(length)
            .verified("the chunk length was capped at the bytes that remain");
        Ok(Some(bytes))
    }
}

fn read_artifact_chunk(
    file: &mut NodeFileReader<std::fs::File>,
    charge: nervix_execution::Reservation,
    length: u64,
) -> Result<ChargedBytes, Report<SnapshotStagingError>> {
    let size: usize = length.arch_into();
    let mut bytes = vec![0_u8; size];
    file.read_exact(&mut bytes)
        .map_err(Report::new)
        .change_context(SnapshotStagingError::Read)?;
    Ok(ChargedBytes::from_owned(bytes, charge))
}

/// One complete, verified snapshot on disk, read back one bounded section at a time.
pub(in crate::runtime) struct StagedSnapshot {
    staged: Option<StagedFile>,
    offset: u64,
    length: u64,
    /// Whether the next read starts again from the first byte.
    rewound: bool,
    executor: Executor,
    files: NodeFiles,
}

/// One file that finished a read, returned with what it produced so the reader keeps its file.
struct StagedRead {
    staged: StagedFile,
    result: Result<ChargedBytes, Report<SnapshotStagingError>>,
}

impl StagedSnapshot {
    fn new(staged: StagedFile, length: u64, executor: Executor, files: NodeFiles) -> Self {
        Self {
            staged: Some(staged),
            offset: 0,
            length,
            rewound: true,
            executor,
            files,
        }
    }

    pub(in crate::runtime) fn remaining(&self) -> u64 {
        self.length
            .checked_sub(self.offset)
            .assured("a staged reader stays within its declared length")
    }

    /// Read the snapshot again from its first byte. The next read seeks there on its storage
    /// place, so nothing touches the file on an async worker.
    pub(in crate::runtime) fn rewind(&mut self) {
        self.offset = 0;
        self.rewound = true;
    }

    /// Read the next `length` bytes when opening a staged checkpoint. Even the framing reads
    /// draw from the opener's working memory, so they can use Quiesce Extra when Data is full.
    /// Reading past the end reports truncation.
    pub(in crate::runtime) async fn read(
        &mut self,
        length: u64,
    ) -> Result<ChargedBytes, Report<SnapshotStagingError>> {
        let truncated = || {
            Report::new(SnapshotStagingError::LengthMismatch {
                actual: self.length,
                declared: length,
            })
        };
        let Some(end) = self.offset.checked_add(length) else {
            return Err(truncated());
        };
        if end > self.length {
            return Err(truncated());
        }
        let reservation = self
            .executor
            .reserve(
                self.executor.working_data_kind(DataKind::Quiesce),
                length.max(1),
            )
            .await
            .change_context(SnapshotStagingError::Admission)?;
        self.read_admitted(length, reservation).await
    }

    /// Read the next bytes under the caller's reservation. Transfer charges end with the streamed
    /// pieces, before a local consumer opens the checkpoint.
    pub(in crate::runtime) async fn read_admitted(
        &mut self,
        length: u64,
        reservation: nervix_execution::Reservation,
    ) -> Result<ChargedBytes, Report<SnapshotStagingError>> {
        if length > self.remaining() {
            return Err(Report::new(SnapshotStagingError::LengthMismatch {
                actual: self.remaining(),
                declared: length,
            }));
        }
        let end = self
            .offset
            .checked_add(length)
            .assured("a read within the remaining length stays inside the staged snapshot");
        let staged = self
            .staged
            .take()
            .assured("a staged snapshot holds its file between completed storage jobs");
        let block_bound = self.executor.limits().bulk_chunk_bytes.as_u64();
        let rewound = std::mem::take(&mut self.rewound);
        let files = self.files.clone();
        let read = self
            .executor
            .run_blocking(reservation, move |charge, cancellation| {
                let mut staged = staged;
                let file = &mut staged.file;
                let result = if cancellation.is_cancelled() {
                    Err(Report::new(SnapshotStagingError::Cancelled))
                } else if rewound
                    && let Err(error) = files.attempt(NodeFile::StagedArtifact, Op::Seek, || {
                        file.as_file_mut().seek(SeekFrom::Start(0))
                    })
                {
                    Err(Report::new(error).change_context(SnapshotStagingError::Read))
                } else {
                    read_exact(&files, file, charge, length, block_bound, cancellation)
                };
                StagedRead { staged, result }
            })
            .await
            .change_context(SnapshotStagingError::Execution)?;
        self.staged = Some(read.staged);
        let bytes = read.result?;
        self.offset = end;
        Ok(bytes)
    }
}

fn read_exact(
    files: &NodeFiles,
    file: &mut tempfile::NamedTempFile,
    charge: nervix_execution::Reservation,
    length: u64,
    block_bound: u64,
    cancellation: &nervix_execution::Cancellation,
) -> Result<ChargedBytes, Report<SnapshotStagingError>> {
    let mut buffer = BudgetedBuffer::with_limit(charge, length.max(1));
    let mut remaining = length;
    let block_bytes = usize::try_from(length.min(block_bound))
        .verified("the block size is capped at the read block, which fits every pointer width");
    let mut block = vec![0_u8; block_bytes];
    while remaining > 0 {
        cancellation
            .check()
            .change_context(SnapshotStagingError::Cancelled)?;
        let wanted = usize::try_from(remaining.min(block.len().arch_into()))
            .verified("the wanted count is capped at the block length, which is a usize");
        let read = files
            .attempt(NodeFile::StagedArtifact, Op::Read, || {
                file.as_file_mut().read(&mut block[..wanted])
            })
            .map_err(Report::new)
            .change_context(SnapshotStagingError::Read)?;
        if read == 0 {
            return Err(Report::new(SnapshotStagingError::LengthMismatch {
                actual: length
                    .checked_sub(remaining)
                    .verified("the loop only ever subtracts bytes it has already read"),
                declared: length,
            }));
        }
        buffer
            .write_all(&block[..read])
            .map_err(Report::new)
            .change_context(SnapshotStagingError::Read)?;
        let read: u64 = read.arch_into();
        remaining = remaining
            .checked_sub(read)
            .verified("a read is bounded by the wanted count, which is bounded by remaining");
    }
    Ok(ChargedBytes::from_buffer(buffer))
}
