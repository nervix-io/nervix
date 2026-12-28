//! The bounded on-disk staging area a sealed snapshot is received into before it is opened, and
//! an artifact the node assembles, such as a backup archive, is written into before it is served.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The staging quota, the temporary file one transfer or artifact writes into, the
//!   length and digest check that accepts it, and the bounded sequential reads that open it
//!   afterwards.
//! - **Depends on.** The executor that admits and charges filesystem work and bulk memory, and the
//!   directory the node stages into.
//! - **Must not know.** What a snapshot or an artifact contains, which state it belongs to, or how
//!   its bytes arrived.
//!
//! A transfer larger than the node's transfer-memory budget is normal: the bytes land on disk as
//! they arrive and are read back one bounded section at a time, so no step of a transfer holds a
//! whole snapshot in memory.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

mod encoding;
#[cfg(all(test, feature = "testing"))]
mod fault_tests;
mod mapped;
mod pieces;

use std::{
    io::{Read as _, Seek as _, SeekFrom, Write as _},
    path::PathBuf,
};

use arch_into::ArchInto as _;
/// Non-security BLAKE3: staged artifact digests check content; the selected owner scopes it.
use blake3::Hasher;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{BudgetedBuffer, ChargedBytes, DataKind, Executor};
use nervix_primitives::sync::OwnedSemaphorePermit;
use thiserror::Error;

pub(in crate::runtime) use self::mapped::MappedArtifact;
pub(crate) use self::pieces::{StagedPieces, StagedPiecesMark};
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
    #[error(
        "a staged snapshot of {actual} bytes exceeds the {limit} bytes of node staging quota that \
         remain"
    )]
    QuotaExceeded { actual: u64, limit: u64 },
    #[error("the staged snapshot is {actual} bytes where {declared} were declared")]
    LengthMismatch { actual: u64, declared: u64 },
    #[error("the staged snapshot does not match the digest its source declared")]
    DigestMismatch,
    #[error("the node staging quota cannot hold another {requested} bytes now")]
    Full { requested: u64 },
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

/// How many staging bytes one quota permit stands for. A quota this large is counted in blocks so
/// the whole node budget fits the permit count a semaphore is expressed in.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "quota permits account for staging bytes in one-MiB blocks within the semaphore \
                  count"
    )
)]
const STAGING_PERMIT_BYTES: u64 = 1024 * 1024;

/// The node's staging area: one directory and the quota every transfer into it shares.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct SnapshotStaging {
    root: PathBuf,
    executor: Executor,
    limits: SnapshotStagingLimits,
    quota: nervix_primitives::sync::Arc<StagingQuota>,
    /// The node's handle on its own files, which every staging file operation runs through.
    files: NodeFiles,
}

#[derive(Debug)]
struct StagingQuota {
    permits: nervix_primitives::sync::StdArc<nervix_primitives::sync::Semaphore>,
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
        let blocks = limits.staging_bytes.div_ceil(STAGING_PERMIT_BYTES);
        // A configured quota beyond what this platform can count in permits becomes the largest
        // permit count it can express: the cap is the meaning here, not an avoided decision.
        let permits = usize::try_from(blocks).unwrap_or(usize::MAX);
        Self {
            root,
            executor,
            limits,
            quota: nervix_primitives::sync::Arc::new(StagingQuota {
                permits: nervix_primitives::sync::StdArc::new(
                    nervix_primitives::sync::Semaphore::new(permits),
                ),
            }),
            files,
        }
    }

    /// Reserve staging disk for a snapshot or artifact of `length` bytes and open the file it
    /// lands in.
    ///
    /// The quota is taken before the first chunk is written, so a node that cannot hold the
    /// declared snapshot refuses the transfer instead of discovering it when the disk fills.
    pub(crate) async fn stage(
        &self,
        length: u64,
    ) -> Result<StagedSnapshotWriter, Report<SnapshotStagingError>> {
        let blocks = self.quota_blocks(length)?;
        let reservation = nervix_primitives::sync::StdArc::clone(&self.quota.permits)
            .acquire_many_owned(blocks)
            .await
            .map_err(|_| {
                Report::new(SnapshotStagingError::QuotaExceeded {
                    actual: length,
                    limit: self.limits.staging_bytes,
                })
            })?;
        self.open(length, reservation).await
    }

    /// The same as [`Self::stage`], refusing rather than waiting when the quota cannot hold
    /// `length` more bytes now.
    pub(crate) async fn try_stage(
        &self,
        length: u64,
    ) -> Result<StagedSnapshotWriter, Report<SnapshotStagingError>> {
        let blocks = self.quota_blocks(length)?;
        let reservation = nervix_primitives::sync::StdArc::clone(&self.quota.permits)
            .try_acquire_many_owned(blocks)
            .map_err(|_| Report::new(SnapshotStagingError::Full { requested: length }))?;
        self.open(length, reservation).await
    }

    /// The quota permits `length` staged bytes take, or a refusal when the snapshot is larger than
    /// the whole quota: its permits could never all be free, so waiting for them would never end.
    fn quota_blocks(&self, length: u64) -> Result<u32, Report<SnapshotStagingError>> {
        if length > self.limits.staging_bytes {
            return Err(Report::new(SnapshotStagingError::QuotaExceeded {
                actual: length,
                limit: self.limits.staging_bytes,
            }));
        }
        let blocks = length.div_ceil(STAGING_PERMIT_BYTES).max(1);
        u32::try_from(blocks).map_err(|_| {
            Report::new(SnapshotStagingError::QuotaExceeded {
                actual: length,
                limit: self.limits.staging_bytes,
            })
        })
    }

    /// Opens the staging file `length` bytes land in, holding `reservation` for as long as they
    /// exist.
    /// Non-security BLAKE3: starts a checksum for the quota-owned selected snapshot artifact.
    async fn open(
        &self,
        length: u64,
        reservation: OwnedSemaphorePermit,
    ) -> Result<StagedSnapshotWriter, Report<SnapshotStagingError>> {
        let root = self.root.clone();
        let executor = self.executor.clone();
        let files = self.files.clone();
        let file = executor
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
                    files
                        .attempt(NodeFile::StagedArtifact, Op::Create, || {
                            tempfile::NamedTempFile::new_in(&root)
                        })
                        .map_err(Report::new)
                        .change_context(SnapshotStagingError::Create)
                },
            )
            .await
            .change_context(SnapshotStagingError::Execution)??;
        Ok(StagedSnapshotWriter {
            file: Some(file),
            hasher: Some(Hasher::new()),
            written: 0,
            declared: length,
            executor,
            files: self.files.clone(),
            _reservation: reservation,
        })
    }
}

/// One incomplete transfer or artifact, writing into its own staging file under the node's quota.
pub(crate) struct StagedSnapshotWriter {
    file: Option<tempfile::NamedTempFile>,
    hasher: Option<Hasher>,
    written: u64,
    declared: u64,
    executor: Executor,
    files: NodeFiles,
    /// Held for as long as the staged bytes exist, so the quota is released when the staged file
    /// is dropped or promoted, and not before.
    _reservation: OwnedSemaphorePermit,
}

/// One file that failed a write, returned with the failure so the writer keeps owning its file.
struct StagedWrite {
    file: tempfile::NamedTempFile,
    hasher: Hasher,
    result: Result<(), Report<SnapshotStagingError>>,
}

impl StagedSnapshotWriter {
    /// Write one already-admitted chunk, refusing bytes past the length the source declared.
    pub(crate) async fn write_chunk(
        &mut self,
        chunk: ChargedBytes,
    ) -> Result<(), Report<SnapshotStagingError>> {
        if chunk.is_empty() {
            return Ok(());
        }
        let chunk_bytes: u64 = chunk.len().arch_into();
        let written = self.written.checked_add(chunk_bytes).ok_or_else(|| {
            Report::new(SnapshotStagingError::LengthMismatch {
                actual: u64::MAX,
                declared: self.declared,
            })
        })?;
        if written > self.declared {
            return Err(Report::new(SnapshotStagingError::LengthMismatch {
                actual: written,
                declared: self.declared,
            }));
        }
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let file = self
            .file
            .take()
            .assured("a staging writer holds its file between completed storage jobs");
        let hasher = self
            .hasher
            .take()
            .assured("a staging writer holds its hasher between completed storage jobs");
        let files = self.files.clone();
        let write = self
            .executor
            .run_blocking(reservation, move |_charge, cancellation| {
                let mut file = file;
                let mut hasher = hasher;
                let result = if cancellation.is_cancelled() {
                    Err(Report::new(SnapshotStagingError::Cancelled))
                } else {
                    // NamedTempFile's Write implementation hides the operating system error code.
                    match files.attempt(NodeFile::StagedArtifact, Op::Write, || {
                        file.as_file_mut().write_all(chunk.as_ref())
                    }) {
                        Ok(()) => {
                            hasher.update(chunk.as_ref());
                            Ok(())
                        }
                        Err(error) => {
                            Err(Report::new(error).change_context(SnapshotStagingError::Write))
                        }
                    }
                };
                StagedWrite {
                    file,
                    hasher,
                    result,
                }
            })
            .await
            .change_context(SnapshotStagingError::Execution)?;
        self.file = Some(write.file);
        self.hasher = Some(write.hasher);
        write.result?;
        self.written = written;
        Ok(())
    }

    /// Synchronize the staged file and accept it only when it is exactly what its source declared.
    ///
    /// A truncated or corrupted transfer fails here, before anything reads it, so a partial
    /// generation never reaches the state it would have replaced.
    pub(in crate::runtime) async fn finish(
        mut self,
        digest: [u8; 32],
    ) -> Result<StagedSnapshot, Report<SnapshotStagingError>> {
        if self.written != self.declared {
            return Err(Report::new(SnapshotStagingError::LengthMismatch {
                actual: self.written,
                declared: self.declared,
            }));
        }
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let file = self
            .file
            .take()
            .assured("an unfinished staging writer owns its file");
        let hasher = self
            .hasher
            .take()
            .assured("an unfinished staging writer owns its hasher");
        let executor = self.executor.clone();
        let length = self.declared;
        let files = self.files.clone();
        let file = executor
            .run_blocking(reservation, move |_charge, cancellation| {
                if cancellation.is_cancelled() {
                    return Err(Report::new(SnapshotStagingError::Cancelled));
                }
                if *hasher.finalize().as_bytes() != digest {
                    return Err(Report::new(SnapshotStagingError::DigestMismatch));
                }
                let mut file = file;
                files
                    .attempt(NodeFile::StagedArtifact, Op::Sync, || {
                        file.as_file_mut().sync_all()
                    })
                    .map_err(Report::new)
                    .change_context(SnapshotStagingError::Write)?;
                files
                    .attempt(NodeFile::StagedArtifact, Op::Seek, || {
                        file.as_file_mut().seek(SeekFrom::Start(0))
                    })
                    .map_err(Report::new)
                    .change_context(SnapshotStagingError::Read)?;
                Ok(file)
            })
            .await
            .change_context(SnapshotStagingError::Execution)??;
        Ok(StagedSnapshot {
            file: Some(file),
            offset: 0,
            length,
            rewound: false,
            executor,
            files: self.files.clone(),
            _reservation: self._reservation,
        })
    }
}

impl StagedSnapshotWriter {
    /// Synchronize a staged artifact this node assembled itself and seal it with the digest of
    /// what was written. There is no source digest to verify against: the artifact is exactly the
    /// bytes this node wrote, and its digest is what later readers check it by.
    pub(crate) async fn finish_artifact(
        mut self,
    ) -> Result<StagedArtifact, Report<SnapshotStagingError>> {
        if self.written != self.declared {
            return Err(Report::new(SnapshotStagingError::LengthMismatch {
                actual: self.written,
                declared: self.declared,
            }));
        }
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let file = self
            .file
            .take()
            .assured("an unfinished staging writer owns its file");
        let hasher = self
            .hasher
            .take()
            .assured("an unfinished staging writer owns its hasher");
        let executor = self.executor.clone();
        let files = self.files.clone();
        let file = executor
            .run_blocking(reservation, move |_charge, cancellation| {
                if cancellation.is_cancelled() {
                    return Err(Report::new(SnapshotStagingError::Cancelled));
                }
                let mut file = file;
                files
                    .attempt(NodeFile::StagedArtifact, Op::Sync, || {
                        file.as_file_mut().sync_all()
                    })
                    .map_err(Report::new)
                    .change_context(SnapshotStagingError::Write)?;
                Ok(file)
            })
            .await
            .change_context(SnapshotStagingError::Execution)??;
        Ok(StagedArtifact {
            file,
            length: self.declared,
            digest: *hasher.finalize().as_bytes(),
            executor,
            files: self.files.clone(),
            _reservation: self._reservation,
        })
    }
}

/// One complete artifact this node assembled, held on disk under the staging quota until it is
/// dropped, and read back by any number of independent readers.
#[derive(Debug)]
pub(crate) struct StagedArtifact {
    file: tempfile::NamedTempFile,
    length: u64,
    digest: [u8; 32],
    executor: Executor,
    files: NodeFiles,
    /// Held for as long as the artifact exists, so the quota is released when it is dropped.
    _reservation: OwnedSemaphorePermit,
}

impl StagedArtifact {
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
        self.file.path()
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
        let path = self.file.path().to_path_buf();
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
    file: Option<tempfile::NamedTempFile>,
    offset: u64,
    length: u64,
    /// Whether the next read starts again from the first byte, after a rewind.
    rewound: bool,
    executor: Executor,
    files: NodeFiles,
    _reservation: OwnedSemaphorePermit,
}

/// One file that finished a read, returned with what it produced so the reader keeps its file.
struct StagedRead {
    file: tempfile::NamedTempFile,
    result: Result<ChargedBytes, Report<SnapshotStagingError>>,
}

impl StagedSnapshot {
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

    /// Read the next `length` bytes, charged against Data for as long as the caller holds them.
    /// A caller with an admitted allowance draws from it. Reading past the end reports truncation.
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
                self.executor.working_data_kind(DataKind::Source),
                length.max(1),
            )
            .await
            .change_context(SnapshotStagingError::Admission)?;
        self.read_admitted(length, reservation).await
    }

    /// Read a complete native checkpoint under the caller's conversion reservation. Transfer
    /// charges end with the streamed pieces, before a local consumer admits the whole checkpoint.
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
        let file = self
            .file
            .take()
            .assured("a staged snapshot holds its file between completed storage jobs");
        let block_bound = self.executor.limits().bulk_chunk_bytes.as_u64();
        let rewound = std::mem::take(&mut self.rewound);
        let files = self.files.clone();
        let read = self
            .executor
            .run_blocking(reservation, move |charge, cancellation| {
                let mut file = file;
                let result = if cancellation.is_cancelled() {
                    Err(Report::new(SnapshotStagingError::Cancelled))
                } else if rewound
                    && let Err(error) = files.attempt(NodeFile::StagedArtifact, Op::Seek, || {
                        file.as_file_mut().seek(SeekFrom::Start(0))
                    })
                {
                    Err(Report::new(error).change_context(SnapshotStagingError::Read))
                } else {
                    read_exact(&files, &mut file, charge, length, block_bound, cancellation)
                };
                StagedRead { file, result }
            })
            .await
            .change_context(SnapshotStagingError::Execution)?;
        self.file = Some(read.file);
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
