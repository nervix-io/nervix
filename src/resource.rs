//! The on-disk store for installed resource versions.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Bounded archive and bundle staging, content-addressed installation of a version,
//!   its manifest and checksums, staging cleanup, and atomic promotion into place.
//! - **Depends on.** The vocabulary's resource identities and the filesystem.
//! - **Must not know.** How a version was uploaded, replicated or referenced. Those are
//!   control-plane use cases; this store installs bytes and reports what is installed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    borrow::Cow,
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::{self, Read as _, Seek as _, Write as _},
    path::{Component, Path, PathBuf},
};

#[cfg(test)]
use arch_into::ArchInto as _;
#[cfg(test)]
use async_tar::{Builder as AsyncTarBuilder, EntryType, Header, HeaderMode};
/// Non-security BLAKE3: resource content checks use authenticated uploads/catalog ownership.
use blake3::Hasher;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Cancellation, ChargedBytes, DataKind, Executor};
use nervix_models::{
    ClusterNodeName, ResourceEntryContent, ResourceId, ResourceManifestEntry, ResourceName,
    ResourceVersion, Timestamp,
};
use serde::{Deserialize, Serialize};
use tar::{
    Archive as TarArchive, Builder as TarBuilder, EntryType as TarEntryType, Header as TarHeader,
    HeaderMode as TarHeaderMode,
};
#[cfg(test)]
use tokio::io::AsyncReadExt;
use tracing::warn;

use crate::node_files::{NodeFile, NodeFileOperation as Op, NodeFileReader, NodeFiles};

mod settings;
pub use settings::{
    ResourceMaxArchiveBytes, ResourceMaxExtractedBytes, ResourceMaxFileCount, ResourceSettings,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceManifest {
    pub resource: ResourceVersion,
    pub entries: Vec<ResourceManifestEntry>,
}

#[derive(Debug, Clone)]
pub struct ResourceStore {
    root: PathBuf,
    /// The node's bounded execution and memory admission. Walking, reading and hashing a version's
    /// contents is bulk work, so it is admitted and charged rather than run on an async worker.
    executor: Executor,
    limits: nervix_primitives::sync::StdArc<
        nervix_primitives::publication::ArcSwap<ResourceStoreLimits>,
    >,
    /// The node's handle on the files it owns, which every storage operation of the store runs
    /// through.
    files: NodeFiles,
}

/// A file in an installed resource version, with the owning node's storage fault handler.
pub(crate) struct ResourceContentFile {
    path: PathBuf,
    files: NodeFiles,
}

impl ResourceContentFile {
    #[cfg(test)]
    pub(crate) fn unowned(path: PathBuf) -> Self {
        Self {
            path,
            files: NodeFiles::unowned(),
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) async fn metadata(&self) -> io::Result<fs::Metadata> {
        self.files
            .attempt_async(
                NodeFile::ResourceContent,
                Op::Inspect,
                tokio::fs::metadata(&self.path),
            )
            .await
    }

    pub(crate) async fn open_async(&self) -> io::Result<NodeFileReader<tokio::fs::File>> {
        let file = self
            .files
            .attempt_async(
                NodeFile::ResourceContent,
                Op::Open,
                tokio::fs::File::open(&self.path),
            )
            .await?;
        Ok(self.files.reader(NodeFile::ResourceContent, file))
    }

    fn open_file(&self) -> io::Result<fs::File> {
        self.files.attempt(NodeFile::ResourceContent, Op::Open, || {
            fs::File::open(&self.path)
        })
    }

    pub(crate) fn open(&self) -> io::Result<NodeFileReader<fs::File>> {
        Ok(self
            .files
            .reader(NodeFile::ResourceContent, self.open_file()?))
    }

    /// Uses the file length as a size hint, as `fs::read` does. A failed size hint is observed
    /// before it is discarded.
    pub(crate) fn read_all(&self) -> io::Result<Vec<u8>> {
        let file = self.open_file()?;
        let metadata = self
            .files
            .attempt(NodeFile::ResourceContent, Op::Inspect, || file.metadata());
        let size = match metadata {
            Ok(metadata) => usize::try_from(metadata.len()).unwrap_or(usize::MAX),
            Err(_) => 0,
        };
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(size)?;
        self.files
            .reader(NodeFile::ResourceContent, file)
            .read_to_end(&mut bytes)?;
        Ok(bytes)
    }
}

/// Per-version disk bounds applied independently to the staged archive and extracted tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceStoreLimits {
    pub max_archive_bytes: u64,
    pub max_extracted_bytes: u64,
    pub max_file_count: u64,
}

impl Default for ResourceStoreLimits {
    /// The limits of the resource settings' defaults.
    fn default() -> Self {
        ResourceSettings::default().limits()
    }
}

/// One open immutable archive. Each read is an ordinary blocking call and allocates at most one
/// configured bulk chunk under its memory charge.
pub struct ResourceArchiveReader {
    file: Option<fs::File>,
    remaining: u64,
    archive_bytes: u64,
    executor: Executor,
    files: NodeFiles,
}

/// One temporary archive assembled from bounded, admitted chunks on blocking threads.
pub struct ResourceArchiveStager {
    path: Option<tempfile::TempPath>,
    file: Option<fs::File>,
    hasher: Option<Hasher>,
    archive_bytes: u64,
    max_archive_bytes: u64,
    executor: Executor,
    files: NodeFiles,
}

/// A complete temporary archive whose byte count and digest describe the staged file.
pub struct StagedResourceArchive {
    path: tempfile::TempPath,
    root_checksum: String,
    archive_bytes: u64,
}

struct OpenArchive {
    file: fs::File,
    archive_bytes: u64,
}

struct ArchiveRead {
    file: fs::File,
    result: Result<ChargedBytes, Report<ResourceStoreError>>,
}

struct OpenArchiveStager {
    path: tempfile::TempPath,
    file: fs::File,
}

struct ArchiveStageWrite {
    file: fs::File,
    hasher: Hasher,
    result: Result<(), Report<ResourceStoreError>>,
}

/// A temporary tree assembled from bounded chunks before it becomes one deterministic archive.
pub(crate) struct ResourceBundleStager {
    root: Option<PathBuf>,
    current_file: Option<PathBuf>,
    file_count: u64,
    extracted_bytes: u64,
    limits: ResourceStoreLimits,
    executor: Executor,
    files: NodeFiles,
}

enum StagedBundleEntry {
    Directory {
        relative: PathBuf,
    },
    File {
        full_path: PathBuf,
        relative: PathBuf,
        size: u64,
    },
}

struct StagedBundleInventory {
    entries: Vec<StagedBundleEntry>,
    file_count: u64,
    total_bytes: u64,
}

#[derive(Clone, Copy)]
enum ArchiveWriteFailure {
    Cancelled,
    QuotaExceeded { actual: u64 },
}

struct ArchiveStagingWriter<'a> {
    file: fs::File,
    files: &'a NodeFiles,
    hasher: Hasher,
    written: u64,
    limit: u64,
    failure: Option<ArchiveWriteFailure>,
    cancellation: &'a Cancellation,
}

impl StagedBundleEntry {
    fn relative(&self) -> &Path {
        match self {
            Self::Directory { relative } | Self::File { relative, .. } => relative,
        }
    }
}

/// Where one resource version is installed: the directory it will finally occupy, the staging
/// directory it is built in, and the content directory inside that staging directory.
#[derive(Debug)]
#[cfg(test)]
struct InstallPaths {
    install_root: PathBuf,
    staging_root: PathBuf,
    content_root: PathBuf,
}

#[derive(Debug)]
struct PendingInstall {
    id: ResourceId,
    install_root: PathBuf,
    staging_root: PathBuf,
    content_root: PathBuf,
    created_by_node: ClusterNodeName,
    created_at: Timestamp,
    /// The node's handle on the files the installation writes.
    files: NodeFiles,
}

/// Where an archive to install is read from.
enum ArchiveSource {
    /// A whole file.
    File(PathBuf),
    /// `length` bytes of a larger file, starting `offset` bytes into it, such as one section of a
    /// backup archive.
    Section {
        path: PathBuf,
        offset: u64,
        length: u64,
    },
}

impl ArchiveSource {
    /// The exact size of the archive.
    fn length(&self, files: &NodeFiles) -> Result<u64, Report<ResourceStoreError>> {
        match self {
            Self::File(path) => Ok(files
                .attempt(NodeFile::ResourceArchive, Op::Inspect, || {
                    fs::metadata(path)
                })
                .change_context(ResourceStoreError::ReadArchive)?
                .len()),
            Self::Section { length, .. } => Ok(*length),
        }
    }

    /// A reader of exactly the archive's bytes.
    fn open(&self, files: &NodeFiles) -> Result<io::Take<fs::File>, Report<ResourceStoreError>> {
        match self {
            Self::File(path) => {
                let file = files
                    .attempt(NodeFile::ResourceArchive, Op::Open, || fs::File::open(path))
                    .change_context(ResourceStoreError::ReadArchive)?;
                let length = files
                    .attempt(NodeFile::ResourceArchive, Op::Inspect, || file.metadata())
                    .change_context(ResourceStoreError::ReadArchive)?
                    .len();
                Ok(file.take(length))
            }
            Self::Section {
                path,
                offset,
                length,
            } => {
                let mut file = files
                    .attempt(NodeFile::ResourceArchive, Op::Open, || fs::File::open(path))
                    .change_context(ResourceStoreError::ReadArchive)?;
                files
                    .attempt(NodeFile::ResourceArchive, Op::Seek, || {
                        file.seek(io::SeekFrom::Start(*offset))
                    })
                    .change_context(ResourceStoreError::ReadArchive)?;
                Ok(file.take(*length))
            }
        }
    }
}

struct ArchiveInstallPlan<'a> {
    source: &'a ArchiveSource,
    declared_archive_bytes: u64,
    declared_root_checksum: &'a str,
    limits: ResourceStoreLimits,
    chunk_bytes: u64,
    expected_resource: Option<&'a ResourceVersion>,
}

#[derive(Debug, thiserror::Error)]
pub enum ResourceStoreError {
    #[error("failed to create resource storage directory")]
    CreateRoot,
    #[error("resource source directory does not exist")]
    MissingSource,
    #[error("resource source must be a directory")]
    InvalidSource,
    #[error("failed to read directory entry")]
    ReadDirectory,
    #[error("failed to read file")]
    ReadFile,
    #[error("failed to serialize manifest")]
    SerializeManifest,
    #[error("failed to write manifest")]
    WriteManifest,
    #[error("failed to write resource archive")]
    WriteArchive,
    #[error("failed to read resource archive")]
    ReadArchive,
    #[error("resource archive is invalid")]
    InvalidArchive,
    #[error("resource archive checksum does not match its declared digest")]
    ArchiveChecksumMismatch,
    #[error("resource archive manifest does not match its published metadata")]
    ResourceMetadataMismatch,
    #[error("resource archive contains {actual} bytes, exceeding the {limit}-byte staging quota")]
    ArchiveQuotaExceeded { actual: u64, limit: u64 },
    #[error(
        "resource archive declares {actual} extracted bytes, exceeding the {limit}-byte \
         extraction quota"
    )]
    ExtractedQuotaExceeded { actual: u64, limit: u64 },
    #[error(
        "resource archive declares {actual} files, exceeding the {limit}-file extraction quota"
    )]
    FileCountQuotaExceeded { actual: u64, limit: u64 },
    #[error("resource archive path escapes bundle root")]
    InvalidArchivePath,
    #[error("resource archive contains an unsupported entry type")]
    UnsupportedArchiveEntry,
    #[error("resource archive contains the same path more than once")]
    DuplicateArchivePath,
    #[error("failed to create resource directory")]
    CreateResourceDir,
    #[error("failed to rename installed resource")]
    RenameResourceDir,
    #[error("failed to delete installed resource")]
    DeleteResourceDir,
    /// The blocking task was cancelled before it ended, as the node stopped. Its panic ends the
    /// process.
    #[error("resource installation task was cancelled")]
    JoinBlockingTask,
    #[error("resource path escapes bundle root")]
    InvalidResourcePath,
    #[error("the node has no bulk capacity for this resource version")]
    Admission,
    #[error("resource archive chunk size must be greater than zero")]
    EmptyArchiveChunk,
    #[error("reading the resource version was cancelled")]
    Cancelled,
    #[error("resource archive ended before its declared size")]
    ArchiveTruncated,
    #[error("resource archive changed size while it was staged")]
    ArchiveSizeChanged,
    #[error("resource archive byte count overflowed while it was staged")]
    ArchiveByteCountOverflow,
    #[error("resource bundle staging has no open file")]
    BundleFileNotOpen,
    #[error("resource bundle contains no files")]
    EmptyBundle,
}

impl ResourceArchiveReader {
    pub fn archive_bytes(&self) -> u64 {
        self.archive_bytes
    }

    pub async fn next_chunk(&mut self) -> Result<Option<ChargedBytes>, Report<ResourceStoreError>> {
        self.next_chunk_for(DataKind::Source).await
    }

    pub(crate) async fn next_chunk_for(
        &mut self,
        kind: DataKind,
    ) -> Result<Option<ChargedBytes>, Report<ResourceStoreError>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let wanted = self
            .remaining
            .min(self.executor.limits().bulk_chunk_bytes.as_u64());
        let reservation = self
            .executor
            .reserve(kind, wanted)
            .await
            .change_context(ResourceStoreError::Admission)?;
        let file = self
            .file
            .take()
            .assured("an archive reader returns its file after every completed storage job");
        let files = self.files.clone();
        let read = self
            .executor
            .run_blocking(reservation, move |charge, cancellation| {
                let mut file = file;
                let result = if cancellation.is_cancelled() {
                    Err(Report::new(ResourceStoreError::Cancelled))
                } else {
                    match usize::try_from(wanted) {
                        Ok(wanted) => {
                            let mut bytes = vec![0_u8; wanted];
                            match files.attempt(NodeFile::ResourceArchive, Op::Read, || {
                                file.read_exact(&mut bytes)
                            }) {
                                Ok(()) => Ok(ChargedBytes::from_owned(bytes, charge)),
                                Err(cause) => Err(Report::new(cause)
                                    .change_context(ResourceStoreError::ArchiveTruncated)),
                            }
                        }
                        Err(_) => Err(Report::new(ResourceStoreError::ReadArchive)),
                    }
                };
                ArchiveRead { file, result }
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)?;
        self.file = Some(read.file);
        let bytes = read.result?;
        let read_bytes = u64::try_from(bytes.len())
            .assured("supported targets have a pointer width no larger than u64");
        self.remaining = self
            .remaining
            .checked_sub(read_bytes)
            .verified("the read size was bounded by the remaining archive bytes");
        Ok(Some(bytes))
    }
}

impl ResourceArchiveStager {
    /// Write one already-admitted chunk without copying it.
    pub async fn write_chunk(
        &mut self,
        chunk: ChargedBytes,
    ) -> Result<(), Report<ResourceStoreError>> {
        if chunk.is_empty() {
            return Ok(());
        }
        let chunk_bytes = u64::try_from(chunk.len())
            .map_err(|_| Report::new(ResourceStoreError::ArchiveByteCountOverflow))?;
        let next_archive_bytes = self
            .archive_bytes
            .checked_add(chunk_bytes)
            .ok_or_else(|| Report::new(ResourceStoreError::ArchiveByteCountOverflow))?;
        if next_archive_bytes > self.max_archive_bytes {
            return Err(Report::new(ResourceStoreError::ArchiveQuotaExceeded {
                actual: next_archive_bytes,
                limit: self.max_archive_bytes,
            }));
        }
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let file = self
            .file
            .take()
            .assured("an archive stager returns its file after every completed storage job");
        let hasher = self
            .hasher
            .take()
            .assured("an archive stager returns its hasher after every completed storage job");
        let files = self.files.clone();
        let write = self
            .executor
            .run_blocking(reservation, move |_charge, cancellation| {
                let mut file = file;
                let mut hasher = hasher;
                let result = if cancellation.is_cancelled() {
                    Err(Report::new(ResourceStoreError::Cancelled))
                } else {
                    match files.attempt(NodeFile::ResourceArchive, Op::Write, || {
                        file.write_all(&chunk)
                    }) {
                        Ok(()) => {
                            hasher.update(&chunk);
                            Ok(())
                        }
                        Err(cause) => {
                            Err(Report::new(cause).change_context(ResourceStoreError::WriteArchive))
                        }
                    }
                };
                ArchiveStageWrite {
                    file,
                    hasher,
                    result,
                }
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)?;
        self.file = Some(write.file);
        self.hasher = Some(write.hasher);
        write.result?;
        self.archive_bytes = next_archive_bytes;
        Ok(())
    }

    /// Flush and sync the staged file before returning its exact size and digest.
    pub async fn finish(mut self) -> Result<StagedResourceArchive, Report<ResourceStoreError>> {
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let path = self
            .path
            .take()
            .assured("an unfinished archive stager owns its temporary path");
        let file = self
            .file
            .take()
            .assured("an unfinished archive stager owns its temporary file");
        let hasher = self
            .hasher
            .take()
            .assured("an unfinished archive stager owns its hasher");
        let archive_bytes = self.archive_bytes;
        let files = self.files.clone();
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                if cancellation.is_cancelled() {
                    return Err(Report::new(ResourceStoreError::Cancelled));
                }
                let mut file = file;
                files
                    .attempt(NodeFile::ResourceArchive, Op::Write, || file.flush())
                    .change_context(ResourceStoreError::WriteArchive)?;
                files
                    .attempt(NodeFile::ResourceArchive, Op::Sync, || file.sync_all())
                    .change_context(ResourceStoreError::WriteArchive)?;
                let hash = hasher.finalize();
                Ok(StagedResourceArchive {
                    path,
                    root_checksum: encode_hex(hash.as_bytes()),
                    archive_bytes,
                })
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)?
    }
}

impl ResourceBundleStager {
    /// Create one empty file after validating its path and the file-count quota.
    pub(crate) async fn create_file(
        &mut self,
        relative: &Path,
    ) -> Result<(), Report<ResourceStoreError>> {
        let relative = sanitize_archive_path(relative)?;
        let next_file_count = self.file_count.checked_add(1).ok_or_else(|| {
            Report::new(ResourceStoreError::FileCountQuotaExceeded {
                actual: u64::MAX,
                limit: self.limits.max_file_count,
            })
        })?;
        if next_file_count > self.limits.max_file_count {
            return Err(Report::new(ResourceStoreError::FileCountQuotaExceeded {
                actual: next_file_count,
                limit: self.limits.max_file_count,
            }));
        }
        let root = self
            .root
            .as_ref()
            .assured("an unfinished resource bundle stager owns its staging tree");
        let destination = root.join(&relative);
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let files = self.files.clone();
        self.executor
            .run_blocking(
                reservation,
                move |_charge, cancellation| -> Result<(), Report<ResourceStoreError>> {
                    cancellation
                        .check()
                        .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
                    if let Some(parent) = destination.parent() {
                        files
                            .attempt(NodeFile::ResourceDirectory, Op::Create, || {
                                fs::create_dir_all(parent)
                            })
                            .change_context(ResourceStoreError::CreateResourceDir)?;
                    }
                    let file = files
                        .attempt(NodeFile::ResourceContent, Op::Create, || {
                            OpenOptions::new()
                                .write(true)
                                .create_new(true)
                                .open(&destination)
                        })
                        .change_context(ResourceStoreError::CreateResourceDir)?;
                    files
                        .attempt(NodeFile::ResourceContent, Op::Sync, || file.sync_all())
                        .change_context(ResourceStoreError::WriteArchive)
                },
            )
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)??;
        self.current_file = Some(relative);
        self.file_count = next_file_count;
        Ok(())
    }

    /// Append one already-admitted chunk after checking the extracted-byte quota.
    pub(crate) async fn write_chunk(
        &mut self,
        chunk: ChargedBytes,
    ) -> Result<(), Report<ResourceStoreError>> {
        if chunk.is_empty() {
            return Ok(());
        }
        let relative = self
            .current_file
            .as_ref()
            .ok_or_else(|| Report::new(ResourceStoreError::BundleFileNotOpen))?;
        let chunk_bytes = u64::try_from(chunk.len())
            .map_err(|_| Report::new(ResourceStoreError::ArchiveByteCountOverflow))?;
        let next_extracted_bytes =
            self.extracted_bytes
                .checked_add(chunk_bytes)
                .ok_or_else(|| {
                    Report::new(ResourceStoreError::ExtractedQuotaExceeded {
                        actual: u64::MAX,
                        limit: self.limits.max_extracted_bytes,
                    })
                })?;
        if next_extracted_bytes > self.limits.max_extracted_bytes {
            return Err(Report::new(ResourceStoreError::ExtractedQuotaExceeded {
                actual: next_extracted_bytes,
                limit: self.limits.max_extracted_bytes,
            }));
        }
        let root = self
            .root
            .as_ref()
            .assured("an unfinished resource bundle stager owns its staging tree");
        let destination = root.join(relative);
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let files = self.files.clone();
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                cancellation
                    .check()
                    .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
                let mut file = files
                    .attempt(NodeFile::ResourceContent, Op::Open, || {
                        OpenOptions::new().append(true).open(&destination)
                    })
                    .change_context(ResourceStoreError::WriteArchive)?;
                files
                    .attempt(NodeFile::ResourceContent, Op::Write, || {
                        file.write_all(&chunk)
                    })
                    .change_context(ResourceStoreError::WriteArchive)
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)??;
        self.extracted_bytes = next_extracted_bytes;
        Ok(())
    }

    /// Build, hash and sync one deterministic archive, then recursively remove the source tree.
    pub(crate) async fn finish(
        mut self,
    ) -> Result<StagedResourceArchive, Report<ResourceStoreError>> {
        let reservation = self
            .executor
            .reserve(
                DataKind::Source,
                self.executor.limits().bulk_chunk_bytes.as_u64(),
            )
            .await
            .change_context(ResourceStoreError::Admission)?;
        let root = self
            .root
            .take()
            .assured("an unfinished resource bundle stager owns its staging tree");
        let limits = self.limits;
        let files = self.files.clone();
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                let result = build_bundle_archive(&files, &root, limits, cancellation);
                let cleanup = remove_tree_after_failure(&files, &root);
                match (result, cleanup) {
                    (Ok(archive), Ok(())) => Ok(archive),
                    (Err(error), Ok(())) => Err(error),
                    (Ok(_), Err(cleanup_error)) => Err(cleanup_error),
                    (Err(error), Err(cleanup_error)) => {
                        Err(cleanup_error.attach_printable(error.to_string()))
                    }
                }
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)?
    }

    /// Recursively discard a partially received bundle in an ordinary blocking call.
    pub(crate) async fn abort(mut self) -> Result<(), Report<ResourceStoreError>> {
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let root = self
            .root
            .take()
            .assured("an unfinished resource bundle stager owns its staging tree");
        let files = self.files.clone();
        self.executor
            .run_blocking(reservation, move |_charge, _cancellation| {
                remove_tree_after_failure(&files, &root)
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)??;
        Ok(())
    }
}

impl Drop for ResourceBundleStager {
    fn drop(&mut self) {
        let Some(root) = self.root.take() else {
            return;
        };
        let Ok(runtime) = nervix_primitives::runtime::Handle::try_current() else {
            warn!(
                path = %root.display(),
                "resource bundle staging cleanup will resume during the next store startup"
            );
            return;
        };
        let executor = self.executor.clone();
        let files = self.files.clone();
        drop(runtime.spawn(async move {
            let cleanup: Result<(), Report<ResourceStoreError>> = async {
                let reservation = executor
                    .charge_nothing(DataKind::Source);
                executor
                    .run_blocking(reservation,
                        move |_charge, _cancellation| remove_tree_after_failure(&files, &root),
                    )
                    .await
                    .change_context(ResourceStoreError::JoinBlockingTask)??;
                Ok(())
            }
            .await;
            if let Err(error) = cleanup {
                warn!(error = %format_args!("{error:#}"), "failed to clean dropped resource bundle staging tree");
            }
        }));
    }
}

impl StagedResourceArchive {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn root_checksum(&self) -> &str {
        &self.root_checksum
    }

    pub fn archive_bytes(&self) -> u64 {
        self.archive_bytes
    }
}

impl ResourceStore {
    pub fn open(
        root: impl AsRef<Path>,
        executor: Executor,
    ) -> Result<Self, Report<ResourceStoreError>> {
        Self::open_with_limits(root, executor, ResourceStoreLimits::default())
    }

    /// A store no node owns, as a tool or a test opens one: a fault of its storage keeps its
    /// ordinary error.
    pub fn open_with_limits(
        root: impl AsRef<Path>,
        executor: Executor,
        limits: ResourceStoreLimits,
    ) -> Result<Self, Report<ResourceStoreError>> {
        Self::open_for_node(root, executor, limits, NodeFiles::unowned())
    }

    /// The store of a node, whose storage faults reach the node's owner through `files`.
    pub fn open_for_node(
        root: impl AsRef<Path>,
        executor: Executor,
        limits: ResourceStoreLimits,
        files: NodeFiles,
    ) -> Result<Self, Report<ResourceStoreError>> {
        if executor.limits().bulk_chunk_bytes.as_u64() == 0 {
            return Err(Report::new(ResourceStoreError::EmptyArchiveChunk));
        }
        let root = root.as_ref().to_path_buf();
        files
            .attempt(NodeFile::ResourceDirectory, Op::Create, || {
                fs::create_dir_all(&root)
            })
            .change_context(ResourceStoreError::CreateRoot)?;
        Ok(Self {
            root,
            executor,
            limits: nervix_primitives::sync::StdArc::new(
                nervix_primitives::publication::ArcSwap::from_pointee(limits),
            ),
            files,
        })
    }

    pub(crate) fn install_limits(&self, limits: ResourceStoreLimits) {
        self.limits
            .store(nervix_primitives::sync::StdArc::new(limits));
    }

    pub fn limits(&self) -> ResourceStoreLimits {
        **self.limits.load()
    }

    pub fn validate_archive_bytes(
        &self,
        archive_bytes: u64,
    ) -> Result<(), Report<ResourceStoreError>> {
        let limit = self.limits().max_archive_bytes;
        if archive_bytes > limit {
            return Err(Report::new(ResourceStoreError::ArchiveQuotaExceeded {
                actual: archive_bytes,
                limit,
            }));
        }
        Ok(())
    }

    pub fn validate_extracted_bytes(
        &self,
        extracted_bytes: u64,
    ) -> Result<(), Report<ResourceStoreError>> {
        let limit = self.limits().max_extracted_bytes;
        if extracted_bytes > limit {
            return Err(Report::new(ResourceStoreError::ExtractedQuotaExceeded {
                actual: extracted_bytes,
                limit,
            }));
        }
        Ok(())
    }

    pub fn validate_file_count(&self, file_count: u64) -> Result<(), Report<ResourceStoreError>> {
        let limit = self.limits().max_file_count;
        if file_count > limit {
            return Err(Report::new(ResourceStoreError::FileCountQuotaExceeded {
                actual: file_count,
                limit,
            }));
        }
        Ok(())
    }

    /// Admit bytes received outside the executor before a staging worker retains them.
    pub async fn admit_staging_bytes(
        &self,
        bytes: &[u8],
    ) -> Result<ChargedBytes, Report<ResourceStoreError>> {
        let bytes_len = u64::try_from(bytes.len())
            .map_err(|_| Report::new(ResourceStoreError::ArchiveByteCountOverflow))?;
        let reservation = self
            .executor
            .reserve(DataKind::Source, bytes_len)
            .await
            .change_context(ResourceStoreError::Admission)?;
        Ok(ChargedBytes::from_owned(bytes.to_vec(), reservation))
    }

    pub(crate) fn staging_chunk_bytes(&self) -> usize {
        let bytes = self
            .executor
            .limits()
            .bulk_chunk_bytes
            .as_u64()
            .min(self.executor.budget_capacity(DataKind::Source));
        usize::try_from(bytes).verified("the executor's chunk size fits in usize")
    }

    /// Create a private temporary tree whose writes and cleanup are ordinary blocking calls.
    pub(crate) async fn create_bundle_stager(
        &self,
    ) -> Result<ResourceBundleStager, Report<ResourceStoreError>> {
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let parent = self.root.clone();
        let files = self.files.clone();
        let root = self
            .executor
            .run_blocking(
                reservation,
                move |_charge, cancellation| -> Result<PathBuf, Report<ResourceStoreError>> {
                    cancellation
                        .check()
                        .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
                    let directory = files
                        .attempt(NodeFile::ResourceDirectory, Op::Create, || {
                            tempfile::Builder::new()
                                .prefix(".upload-")
                                .suffix(".staging")
                                .tempdir_in(&parent)
                        })
                        .change_context(ResourceStoreError::CreateResourceDir)?;
                    Ok(directory.keep())
                },
            )
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)??;
        Ok(ResourceBundleStager {
            root: Some(root),
            current_file: None,
            file_count: 0,
            extracted_bytes: 0,
            limits: self.limits(),
            executor: self.executor.clone(),
            files: self.files.clone(),
        })
    }

    /// Create a temporary archive and open it in an ordinary blocking call.
    /// Non-security BLAKE3: starts an immutable content checksum, not a signature.
    pub async fn create_archive_stager(
        &self,
    ) -> Result<ResourceArchiveStager, Report<ResourceStoreError>> {
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let parent = self.root.clone();
        let files = self.files.clone();
        let opened = self
            .executor
            .run_blocking(reservation, move |_charge, cancellation| {
                if cancellation.is_cancelled() {
                    return Err(Report::new(ResourceStoreError::Cancelled));
                }
                let temporary = files
                    .attempt(NodeFile::ResourceArchive, Op::Create, || {
                        tempfile::Builder::new()
                            .prefix(".archive-")
                            .suffix(".staging")
                            .tempfile_in(&parent)
                    })
                    .change_context(ResourceStoreError::WriteArchive)?;
                let (file, path) = temporary.into_parts();
                Ok(OpenArchiveStager { path, file })
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)??;
        Ok(ResourceArchiveStager {
            path: Some(opened.path),
            file: Some(opened.file),
            hasher: Some(Hasher::new()),
            archive_bytes: 0,
            max_archive_bytes: self.limits().max_archive_bytes,
            executor: self.executor.clone(),
            files: self.files.clone(),
        })
    }

    /// Remove staging paths left by a process that stopped before atomic promotion.
    pub async fn cleanup_abandoned_staging(&self) -> Result<(), Report<ResourceStoreError>> {
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let root = self.root.clone();
        let files = self.files.clone();
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                cleanup_staging_paths(&files, &root, 2, cancellation)
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)??;
        Ok(())
    }

    /// Walk, read and hash one version's installed contents as a plain blocking call, as operator
    /// files are read.
    ///
    /// This is the only entry point for that work. It is charged before it allocates, and it stops
    /// between files when the caller stops waiting rather than reading a whole tree it will
    /// discard.
    #[cfg(test)]
    async fn manifest_entries(
        &self,
        content_root: PathBuf,
    ) -> Result<Vec<ResourceManifestEntry>, Report<ResourceStoreError>> {
        let reservation = self
            .executor
            .reserve(
                DataKind::Source,
                self.executor.limits().bulk_chunk_bytes.as_u64(),
            )
            .await
            .change_context(ResourceStoreError::Admission)?;
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                collect_manifest_entries(&content_root, cancellation)
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)?
    }

    #[cfg(test)]
    pub async fn install_from_directory(
        &self,
        id: ResourceId,
        source_dir: impl AsRef<Path>,
        created_by_node: ClusterNodeName,
        created_at: Timestamp,
    ) -> Result<ResourceManifest, Report<ResourceStoreError>> {
        let source_dir = source_dir.as_ref();
        if !source_dir.exists() {
            return Err(Report::new(ResourceStoreError::MissingSource));
        }
        if !source_dir.is_dir() {
            return Err(Report::new(ResourceStoreError::InvalidSource));
        }

        let install = self
            .prepare_install(id, created_by_node, created_at)
            .await?;
        copy_directory_recursive(source_dir, &install.content_root).await?;
        self.finalize_install(install).await
    }

    pub fn manifest_path(&self, id: &ResourceId) -> PathBuf {
        self.version_root(id).join("manifest.json")
    }

    pub fn content_root(&self, id: &ResourceId) -> PathBuf {
        self.version_root(id).join("content")
    }

    pub fn archive_path(&self, id: &ResourceId) -> PathBuf {
        self.version_root(id).join("archive.tar")
    }

    pub async fn remove_version(&self, id: &ResourceId) -> Result<(), Report<ResourceStoreError>> {
        let install_root = self.version_root(id);
        let staging_root = self.staging_root(id);
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let files = self.files.clone();
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                remove_resource_paths(&files, &install_root, &staging_root, cancellation)
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)??;
        Ok(())
    }

    /// Open one immutable installed archive in an ordinary blocking call. The returned reader
    /// retains that handle and performs each bounded read through the same execution policy.
    pub async fn open_archive(
        &self,
        id: &ResourceId,
    ) -> Result<ResourceArchiveReader, Report<ResourceStoreError>> {
        let reservation = self.executor.charge_nothing(DataKind::Source);
        let archive_path = self.archive_path(id);
        let files = self.files.clone();
        let opened = self
            .executor
            .run_blocking(
                reservation,
                move |_charge, cancellation| -> Result<OpenArchive, Report<ResourceStoreError>> {
                    if cancellation.is_cancelled() {
                        return Err(Report::new(ResourceStoreError::Cancelled));
                    }
                    let file = files
                        .attempt(NodeFile::ResourceArchive, Op::Open, || {
                            fs::File::open(&archive_path)
                        })
                        .change_context(ResourceStoreError::ReadArchive)?;
                    let archive_bytes = files
                        .attempt(NodeFile::ResourceArchive, Op::Inspect, || file.metadata())
                        .change_context(ResourceStoreError::ReadArchive)?
                        .len();
                    Ok(OpenArchive {
                        file,
                        archive_bytes,
                    })
                },
            )
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)??;
        Ok(ResourceArchiveReader {
            file: Some(opened.file),
            remaining: opened.archive_bytes,
            archive_bytes: opened.archive_bytes,
            executor: self.executor.clone(),
            files: self.files.clone(),
        })
    }

    /// Read an installed manifest, or report ordinary absence when this copy is not installed.
    /// Other filesystem and decoding failures retain their typed causes, and a fault of the
    /// storage itself also reaches the node's owner. A manifest that decodes badly from a healthy
    /// disk is an ordinary failure.
    pub async fn read_manifest(
        &self,
        id: &ResourceId,
    ) -> Result<Option<ResourceManifest>, Report<ResourceStoreError>> {
        let reservation = self
            .executor
            .reserve(
                DataKind::Source,
                self.executor.limits().bulk_chunk_bytes.as_u64(),
            )
            .await
            .change_context(ResourceStoreError::Admission)?;
        let manifest_path = self.manifest_path(id);
        let chunk_bytes = usize::try_from(self.executor.limits().bulk_chunk_bytes.as_u64())
            .change_context(ResourceStoreError::ReadFile)?;
        let files = self.files.clone();
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                if cancellation.is_cancelled() {
                    return Err(Report::new(ResourceStoreError::Cancelled));
                }
                let opened = files.attempt(NodeFile::ResourceManifest, Op::Open, || {
                    fs::File::open(&manifest_path)
                });
                let file = match opened {
                    Ok(file) => file,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                    Err(error) => {
                        return Err(Report::new(error).change_context(ResourceStoreError::ReadFile));
                    }
                };
                let reader = std::io::BufReader::with_capacity(
                    chunk_bytes,
                    files.reader(NodeFile::ResourceManifest, file),
                );
                let manifest = serde_json::from_reader(reader)
                    .change_context(ResourceStoreError::SerializeManifest)?;
                Ok(Some(manifest))
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)?
    }

    pub async fn install_from_archive_path(
        &self,
        id: ResourceId,
        archive_path: impl AsRef<Path>,
        root_checksum: String,
        created_by_node: ClusterNodeName,
        created_at: Timestamp,
    ) -> Result<ResourceManifest, Report<ResourceStoreError>> {
        self.install_archive_path(
            id,
            ArchiveSource::File(archive_path.as_ref().to_path_buf()),
            root_checksum,
            created_by_node,
            created_at,
            None,
        )
        .await
    }

    /// Verify every published field before atomically installing a replicated archive.
    pub async fn install_replica_from_archive_path(
        &self,
        resource: ResourceVersion,
        archive_path: impl AsRef<Path>,
    ) -> Result<ResourceManifest, Report<ResourceStoreError>> {
        self.install_archive_path(
            resource.id.clone(),
            ArchiveSource::File(archive_path.as_ref().to_path_buf()),
            resource.root_checksum.clone(),
            resource.created_by_node.clone(),
            resource.created_at,
            Some(resource),
        )
        .await
    }

    /// Verify every published field of `resource` before atomically installing the archive that
    /// `length` bytes of `archive_path` hold from `offset`, such as a section of a backup archive.
    pub async fn install_replica_from_archive_section(
        &self,
        executor: &Executor,
        resource: ResourceVersion,
        archive_path: impl AsRef<Path>,
        offset: u64,
        length: u64,
    ) -> Result<ResourceManifest, Report<ResourceStoreError>> {
        let store = Self {
            executor: executor.clone(),
            ..self.clone()
        };
        store
            .install_archive_path(
                resource.id.clone(),
                ArchiveSource::Section {
                    path: archive_path.as_ref().to_path_buf(),
                    offset,
                    length,
                },
                resource.root_checksum.clone(),
                resource.created_by_node.clone(),
                resource.created_at,
                Some(resource),
            )
            .await
    }

    async fn install_archive_path(
        &self,
        id: ResourceId,
        source: ArchiveSource,
        root_checksum: String,
        created_by_node: ClusterNodeName,
        created_at: Timestamp,
        expected_resource: Option<ResourceVersion>,
    ) -> Result<ResourceManifest, Report<ResourceStoreError>> {
        let install_root = self.version_root(&id);
        let staging_root = self.staging_root(&id);
        let content_root = staging_root.join("content");
        let install = PendingInstall {
            id,
            install_root,
            staging_root,
            content_root,
            created_by_node,
            created_at,
            files: self.files.clone(),
        };
        let reservation = self
            .executor
            .reserve(
                DataKind::Source,
                self.executor.limits().bulk_chunk_bytes.as_u64(),
            )
            .await
            .change_context(ResourceStoreError::Admission)?;
        let limits = self.limits();
        let chunk_bytes = self.executor.limits().bulk_chunk_bytes.as_u64();
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                install_archive(
                    install,
                    &source,
                    &root_checksum,
                    limits,
                    chunk_bytes,
                    expected_resource.as_ref(),
                    cancellation,
                )
            })
            .await
            .change_context(ResourceStoreError::JoinBlockingTask)?
    }

    pub fn resolve_content_path(
        &self,
        id: &ResourceId,
        path: &str,
    ) -> Result<PathBuf, Report<ResourceStoreError>> {
        let relative = sanitize_relative_path(path)?;
        Ok(self.content_root(id).join(relative))
    }

    pub(crate) fn resolve_content_file(
        &self,
        id: &ResourceId,
        path: &str,
    ) -> Result<ResourceContentFile, Report<ResourceStoreError>> {
        Ok(ResourceContentFile {
            path: self.resolve_content_path(id, path)?,
            files: self.files.clone(),
        })
    }

    pub(crate) fn node_files(&self) -> &NodeFiles {
        &self.files
    }

    fn resource_root(&self, id: &ResourceId) -> PathBuf {
        self.root
            .join(id.domain.as_str())
            .join(Self::resource_directory(&id.identifier).as_ref())
    }

    /// The name of the directory that holds a resource's versions. A resource name may begin with
    /// a dot, and so may name the directory itself or its parent, or be taken for one of the
    /// staging directories the store names with a leading dot. Such a name's leading dot is
    /// written `%2E`; `%` is outside the name alphabet, so no other resource's directory has that
    /// name. A domain name holds no dot, so a domain's directory is its name.
    fn resource_directory(identifier: &ResourceName) -> Cow<'_, str> {
        match identifier.as_str().strip_prefix('.') {
            Some(rest) => Cow::Owned(format!("%2E{rest}")),
            None => Cow::Borrowed(identifier.as_str()),
        }
    }

    fn version_root(&self, id: &ResourceId) -> PathBuf {
        self.resource_root(id).join(id.version.to_string())
    }

    fn staging_root(&self, id: &ResourceId) -> PathBuf {
        self.resource_root(id)
            .join(format!(".{}.staging", id.version))
    }

    #[cfg(test)]
    async fn prepare_install_paths(
        &self,
        id: &ResourceId,
    ) -> Result<InstallPaths, Report<ResourceStoreError>> {
        let install_root = self.version_root(id);
        if install_root.exists() {
            tokio::fs::remove_dir_all(&install_root)
                .await
                .map_err(|_| Report::new(ResourceStoreError::RenameResourceDir))?;
        }

        let staging_root = self.staging_root(id);
        if staging_root.exists() {
            tokio::fs::remove_dir_all(&staging_root)
                .await
                .map_err(|_| Report::new(ResourceStoreError::RenameResourceDir))?;
        }
        let content_root = staging_root.join("content");
        tokio::fs::create_dir_all(&content_root)
            .await
            .map_err(|_| Report::new(ResourceStoreError::CreateResourceDir))?;
        Ok(InstallPaths {
            install_root,
            staging_root,
            content_root,
        })
    }

    #[cfg(test)]
    async fn prepare_install(
        &self,
        id: ResourceId,
        created_by_node: ClusterNodeName,
        created_at: Timestamp,
    ) -> Result<PendingInstall, Report<ResourceStoreError>> {
        let paths = self.prepare_install_paths(&id).await?;
        Ok(PendingInstall {
            id,
            install_root: paths.install_root,
            staging_root: paths.staging_root,
            content_root: paths.content_root,
            created_by_node,
            created_at,
            files: self.files.clone(),
        })
    }

    #[cfg(test)]
    async fn finalize_install(
        &self,
        install: PendingInstall,
    ) -> Result<ResourceManifest, Report<ResourceStoreError>> {
        let entries = self.manifest_entries(install.content_root.clone()).await?;
        let root_checksum = write_archive_file(
            &install.content_root,
            &entries,
            &install.staging_root.join("archive.tar"),
        )
        .await?;
        self.finalize_install_with_root_checksum(install, root_checksum, entries)
            .await
    }

    #[cfg(test)]
    async fn finalize_install_with_root_checksum(
        &self,
        install: PendingInstall,
        root_checksum: String,
        entries: Vec<ResourceManifestEntry>,
    ) -> Result<ResourceManifest, Report<ResourceStoreError>> {
        let total_bytes = entries.iter().map(|entry| entry.content.size()).sum();
        let file_count = entries
            .iter()
            .filter(|entry| entry.content.is_file())
            .count()
            .arch_into();
        let archive_bytes = tokio::fs::metadata(install.staging_root.join("archive.tar"))
            .await
            .map_err(|_| Report::new(ResourceStoreError::ReadArchive))?
            .len();
        let manifest_checksum = manifest_checksum(&entries)?;
        let resource = ResourceVersion {
            id: install.id.clone(),
            root_checksum,
            manifest_checksum,
            file_count,
            total_bytes,
            archive_bytes,
            created_at: install.created_at,
            created_by_node: install.created_by_node,
        };
        let manifest = ResourceManifest { resource, entries };
        let manifest_path = install.staging_root.join("manifest.json");
        let manifest_bytes = serde_json::to_vec_pretty(&manifest)
            .change_context(ResourceStoreError::SerializeManifest)?;
        tokio::fs::write(&manifest_path, manifest_bytes)
            .await
            .map_err(|_| Report::new(ResourceStoreError::WriteManifest))?;

        if let Some(parent) = install.install_root.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|_| Report::new(ResourceStoreError::CreateResourceDir))?;
        }
        tokio::fs::rename(&install.staging_root, &install.install_root)
            .await
            .map_err(|_| Report::new(ResourceStoreError::RenameResourceDir))?;
        Ok(manifest)
    }
}

#[cfg(test)]
async fn write_archive_file(
    root: &Path,
    entries: &[ResourceManifestEntry],
    destination: &Path,
) -> Result<String, Report<ResourceStoreError>> {
    let file = tokio::fs::File::create(destination)
        .await
        .map_err(|_| Report::new(ResourceStoreError::WriteArchive))?;
    let mut archive = AsyncTarBuilder::new(file);
    archive.mode(HeaderMode::Deterministic);

    for entry in entries {
        nervix_primitives::task::consume_budget().await;
        let mut header = Header::new_ustar();
        header.set_mtime(0);
        header.set_uid(0);
        header.set_gid(0);

        let entry_path = Path::new(&entry.path);
        match entry.content {
            ResourceEntryContent::Directory => {
                header.set_size(0);
                header.set_mode(0o755);
                header.set_entry_type(EntryType::Directory);
                header.set_cksum();
                archive
                    .append_data(&mut header, entry_path, tokio::io::empty())
                    .await
                    .map_err(|_| Report::new(ResourceStoreError::WriteArchive))?;
            }
            ResourceEntryContent::File { .. } => {
                let path = root.join(entry_path);
                let size = tokio::fs::metadata(&path)
                    .await
                    .map_err(|_| Report::new(ResourceStoreError::ReadFile))?
                    .len();
                header.set_size(size);
                header.set_mode(0o644);
                header.set_entry_type(EntryType::Regular);
                header.set_cksum();
                let file = tokio::fs::File::open(&path)
                    .await
                    .map_err(|_| Report::new(ResourceStoreError::ReadFile))?;
                archive
                    .append_data(&mut header, entry_path, file)
                    .await
                    .map_err(|_| Report::new(ResourceStoreError::WriteArchive))?;
            }
        }
    }

    let _file = archive
        .into_inner()
        .await
        .map_err(|_| Report::new(ResourceStoreError::WriteArchive))?;
    checksum_path(destination).await
}

fn install_archive(
    install: PendingInstall,
    source: &ArchiveSource,
    declared_root_checksum: &str,
    limits: ResourceStoreLimits,
    chunk_bytes: u64,
    expected_resource: Option<&ResourceVersion>,
    cancellation: &Cancellation,
) -> Result<ResourceManifest, Report<ResourceStoreError>> {
    let files = &install.files;
    let result = (|| {
        let declared_archive_bytes = source.length(files)?;
        if install.staging_root.exists() {
            remove_tree(files, &install.staging_root, cancellation)?;
        }
        if declared_archive_bytes > limits.max_archive_bytes {
            return Err(Report::new(ResourceStoreError::ArchiveQuotaExceeded {
                actual: declared_archive_bytes,
                limit: limits.max_archive_bytes,
            }));
        }
        files
            .attempt(NodeFile::ResourceDirectory, Op::Create, || {
                fs::create_dir_all(&install.content_root)
            })
            .change_context(ResourceStoreError::CreateResourceDir)?;

        install_archive_into_staging(
            files,
            &install,
            ArchiveInstallPlan {
                source,
                declared_archive_bytes,
                declared_root_checksum,
                limits,
                chunk_bytes,
                expected_resource,
            },
            cancellation,
        )
    })();
    match result {
        Ok(manifest) => Ok(manifest),
        Err(error) => {
            if install.staging_root.exists()
                && let Err(cleanup_error) = remove_tree_after_failure(files, &install.staging_root)
            {
                return Err(cleanup_error.attach_printable(error.to_string()));
            }
            Err(error)
        }
    }
}

fn install_archive_into_staging(
    files: &NodeFiles,
    install: &PendingInstall,
    plan: ArchiveInstallPlan<'_>,
    cancellation: &Cancellation,
) -> Result<ResourceManifest, Report<ResourceStoreError>> {
    let buffer_bytes = usize::try_from(plan.chunk_bytes)
        .map_err(|_| Report::new(ResourceStoreError::Admission))?;
    let mut buffer = vec![0_u8; buffer_bytes];
    let staged_archive_path = install.staging_root.join("archive.tar");
    let (root_checksum, archive_bytes) = copy_archive_to_staging(
        files,
        plan.source,
        &staged_archive_path,
        plan.limits.max_archive_bytes,
        &mut buffer,
        cancellation,
    )?;
    if archive_bytes != plan.declared_archive_bytes {
        return Err(Report::new(ResourceStoreError::ArchiveSizeChanged));
    }
    if root_checksum != plan.declared_root_checksum {
        return Err(Report::new(ResourceStoreError::ArchiveChecksumMismatch));
    }

    let (entries, total_bytes, file_count) = extract_archive(
        files,
        &staged_archive_path,
        &install.content_root,
        plan.limits,
        &mut buffer,
        cancellation,
    )?;
    let manifest_checksum = manifest_checksum(&entries)?;
    let resource = ResourceVersion {
        id: install.id.clone(),
        root_checksum,
        manifest_checksum,
        file_count,
        total_bytes,
        archive_bytes,
        created_at: install.created_at,
        created_by_node: install.created_by_node.clone(),
    };
    if let Some(expected_resource) = plan.expected_resource
        && &resource != expected_resource
    {
        return Err(Report::new(ResourceStoreError::ResourceMetadataMismatch));
    }
    let manifest = ResourceManifest { resource, entries };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)
        .change_context(ResourceStoreError::SerializeManifest)?;
    let mut manifest_file = files
        .attempt(NodeFile::ResourceManifest, Op::Create, || {
            fs::File::create(install.staging_root.join("manifest.json"))
        })
        .change_context(ResourceStoreError::WriteManifest)?;
    files
        .attempt(NodeFile::ResourceManifest, Op::Write, || {
            manifest_file.write_all(&manifest_bytes)
        })
        .change_context(ResourceStoreError::WriteManifest)?;
    files
        .attempt(NodeFile::ResourceManifest, Op::Sync, || {
            manifest_file.sync_all()
        })
        .change_context(ResourceStoreError::WriteManifest)?;
    sync_directories_recursive(files, &install.staging_root, cancellation)?;

    cancellation
        .check()
        .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
    if install.install_root.exists() {
        remove_tree(files, &install.install_root, cancellation)?;
    }
    files
        .attempt(NodeFile::ResourceDirectory, Op::Rename, || {
            fs::rename(&install.staging_root, &install.install_root)
        })
        .change_context(ResourceStoreError::RenameResourceDir)?;
    let parent = install
        .install_root
        .parent()
        .assured("a version directory always has a resource parent");
    sync_directory(files, parent)?;
    Ok(manifest)
}

impl ArchiveStagingWriter<'_> {
    fn failure_context(&self) -> ResourceStoreError {
        match self.failure {
            Some(ArchiveWriteFailure::Cancelled) => ResourceStoreError::Cancelled,
            Some(ArchiveWriteFailure::QuotaExceeded { actual }) => {
                ResourceStoreError::ArchiveQuotaExceeded {
                    actual,
                    limit: self.limit,
                }
            }
            None => ResourceStoreError::WriteArchive,
        }
    }

    fn finish(
        self,
        path: tempfile::TempPath,
    ) -> Result<StagedResourceArchive, Report<ResourceStoreError>> {
        let Self {
            file,
            files,
            hasher,
            written,
            failure: _,
            limit: _,
            cancellation: _,
        } = self;
        files
            .attempt(NodeFile::ResourceArchive, Op::Sync, || file.sync_all())
            .change_context(ResourceStoreError::WriteArchive)?;
        Ok(StagedResourceArchive {
            path,
            root_checksum: encode_hex(hasher.finalize().as_bytes()),
            archive_bytes: written,
        })
    }
}

impl std::io::Write for ArchiveStagingWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.cancellation.is_cancelled() {
            self.failure = Some(ArchiveWriteFailure::Cancelled);
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "resource archive construction was cancelled",
            ));
        }
        let bytes_len = u64::try_from(bytes.len())
            .assured("supported targets have a pointer width no larger than u64");
        let Some(next) = self.written.checked_add(bytes_len) else {
            self.failure = Some(ArchiveWriteFailure::QuotaExceeded { actual: u64::MAX });
            return Err(io::Error::other("resource archive byte count overflowed"));
        };
        if next > self.limit {
            self.failure = Some(ArchiveWriteFailure::QuotaExceeded { actual: next });
            return Err(io::Error::other("resource archive staging quota exceeded"));
        }
        let file = &mut self.file;
        let written = self
            .files
            .attempt(NodeFile::ResourceArchive, Op::Write, || file.write(bytes))?;
        self.hasher.update(&bytes[..written]);
        self.written = self
            .written
            .checked_add(
                u64::try_from(written)
                    .assured("supported targets have a pointer width no larger than u64"),
            )
            .verified("the archive write was checked against the remaining quota");
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.cancellation.is_cancelled() {
            self.failure = Some(ArchiveWriteFailure::Cancelled);
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "resource archive construction was cancelled",
            ));
        }
        let file = &mut self.file;
        self.files
            .attempt(NodeFile::ResourceArchive, Op::Write, || file.flush())
    }
}

/// Non-security BLAKE3: identifies a controlled upload bundle; authentication owns upload access.
fn build_bundle_archive(
    files: &NodeFiles,
    root: &Path,
    limits: ResourceStoreLimits,
    cancellation: &Cancellation,
) -> Result<StagedResourceArchive, Report<ResourceStoreError>> {
    let entries = collect_staged_bundle_entries(files, root, limits, cancellation)?;
    let archive_parent = root
        .parent()
        .assured("a bundle staging tree is created inside the resource-store root");
    let temporary = files
        .attempt(NodeFile::ResourceArchive, Op::Create, || {
            tempfile::Builder::new()
                .prefix(".archive-")
                .suffix(".staging")
                .tempfile_in(archive_parent)
        })
        .change_context(ResourceStoreError::WriteArchive)?;
    let (file, path) = temporary.into_parts();
    let writer = ArchiveStagingWriter {
        file,
        files,
        hasher: Hasher::new(),
        written: 0,
        limit: limits.max_archive_bytes,
        failure: None,
        cancellation,
    };
    let mut archive = TarBuilder::new(writer);
    archive.mode(TarHeaderMode::Deterministic);
    archive.follow_symlinks(false);

    for entry in entries {
        cancellation
            .check()
            .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
        let mut header = TarHeader::new_ustar();
        header.set_mtime(0);
        header.set_uid(0);
        header.set_gid(0);
        let result = match entry {
            StagedBundleEntry::Directory { relative } => {
                header.set_size(0);
                header.set_mode(0o755);
                header.set_entry_type(TarEntryType::Directory);
                header.set_cksum();
                archive.append_data(&mut header, relative, io::empty())
            }
            StagedBundleEntry::File {
                full_path,
                relative,
                size,
            } => {
                header.set_size(size);
                header.set_mode(0o644);
                header.set_entry_type(TarEntryType::Regular);
                header.set_cksum();
                let file = files
                    .attempt(NodeFile::ResourceContent, Op::Open, || {
                        fs::File::open(&full_path)
                    })
                    .change_context(ResourceStoreError::ReadFile)?;
                archive.append_data(
                    &mut header,
                    relative,
                    files.reader(NodeFile::ResourceContent, file),
                )
            }
        };
        if let Err(cause) = result {
            return Err(Report::new(cause).change_context(archive.get_ref().failure_context()));
        }
    }

    if let Err(cause) = archive.finish() {
        return Err(Report::new(cause).change_context(archive.get_ref().failure_context()));
    }
    let writer = archive
        .into_inner()
        .verified("the tar builder was already finished successfully");
    writer.finish(path)
}

fn collect_staged_bundle_entries(
    files: &NodeFiles,
    root: &Path,
    limits: ResourceStoreLimits,
    cancellation: &Cancellation,
) -> Result<Vec<StagedBundleEntry>, Report<ResourceStoreError>> {
    let mut inventory = StagedBundleInventory {
        entries: Vec::new(),
        file_count: 0,
        total_bytes: 0,
    };
    collect_staged_bundle_entries_recursive(
        files,
        root,
        root,
        limits,
        cancellation,
        &mut inventory,
    )?;
    if inventory.file_count == 0 {
        return Err(Report::new(ResourceStoreError::EmptyBundle));
    }
    inventory
        .entries
        .sort_by(|left, right| left.relative().cmp(right.relative()));
    Ok(inventory.entries)
}

fn collect_staged_bundle_entries_recursive(
    files: &NodeFiles,
    root: &Path,
    current: &Path,
    limits: ResourceStoreLimits,
    cancellation: &Cancellation,
    inventory: &mut StagedBundleInventory,
) -> Result<(), Report<ResourceStoreError>> {
    let mut listing = files
        .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
            fs::read_dir(current)
        })
        .change_context(ResourceStoreError::ReadDirectory)?;
    while let Some(entry) = files
        .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
            listing.next().transpose()
        })
        .change_context(ResourceStoreError::ReadDirectory)?
    {
        cancellation
            .check()
            .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
        let path = entry.path();
        let relative = path
            .strip_prefix(root)
            .map_err(|_| Report::new(ResourceStoreError::InvalidResourcePath))?
            .to_path_buf();
        let file_type = files
            .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
                entry.file_type()
            })
            .change_context(ResourceStoreError::ReadDirectory)?;
        if file_type.is_dir() {
            inventory
                .entries
                .push(StagedBundleEntry::Directory { relative });
            collect_staged_bundle_entries_recursive(
                files,
                root,
                &path,
                limits,
                cancellation,
                inventory,
            )?;
            continue;
        }
        if !file_type.is_file() {
            return Err(Report::new(ResourceStoreError::UnsupportedArchiveEntry));
        }
        let size = files
            .attempt(NodeFile::ResourceContent, Op::Inspect, || entry.metadata())
            .change_context(ResourceStoreError::ReadFile)?
            .len();
        let next_file_count = inventory.file_count.checked_add(1).ok_or_else(|| {
            Report::new(ResourceStoreError::FileCountQuotaExceeded {
                actual: u64::MAX,
                limit: limits.max_file_count,
            })
        })?;
        if next_file_count > limits.max_file_count {
            return Err(Report::new(ResourceStoreError::FileCountQuotaExceeded {
                actual: next_file_count,
                limit: limits.max_file_count,
            }));
        }
        let next_total_bytes = inventory.total_bytes.checked_add(size).ok_or_else(|| {
            Report::new(ResourceStoreError::ExtractedQuotaExceeded {
                actual: u64::MAX,
                limit: limits.max_extracted_bytes,
            })
        })?;
        if next_total_bytes > limits.max_extracted_bytes {
            return Err(Report::new(ResourceStoreError::ExtractedQuotaExceeded {
                actual: next_total_bytes,
                limit: limits.max_extracted_bytes,
            }));
        }
        inventory.entries.push(StagedBundleEntry::File {
            full_path: path,
            relative,
            size,
        });
        inventory.file_count = next_file_count;
        inventory.total_bytes = next_total_bytes;
    }
    Ok(())
}

/// Non-security BLAKE3: checks upload/replication consistency, not author authenticity.
fn copy_archive_to_staging(
    files: &NodeFiles,
    source: &ArchiveSource,
    destination: &Path,
    max_archive_bytes: u64,
    buffer: &mut [u8],
    cancellation: &Cancellation,
) -> Result<(String, u64), Report<ResourceStoreError>> {
    let mut source = source.open(files)?;
    let mut destination = files
        .attempt(NodeFile::ResourceArchive, Op::Create, || {
            fs::File::create(destination)
        })
        .change_context(ResourceStoreError::WriteArchive)?;
    let mut hasher = Hasher::new();
    let mut total = 0_u64;
    loop {
        cancellation
            .check()
            .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
        let read = files
            .attempt(NodeFile::ResourceArchive, Op::Read, || source.read(buffer))
            .change_context(ResourceStoreError::ReadArchive)?;
        if read == 0 {
            break;
        }
        let read_bytes = u64::try_from(read)
            .assured("supported targets have a pointer width no larger than u64");
        let next_total = total.checked_add(read_bytes).ok_or_else(|| {
            Report::new(ResourceStoreError::ArchiveQuotaExceeded {
                actual: u64::MAX,
                limit: max_archive_bytes,
            })
        })?;
        if next_total > max_archive_bytes {
            return Err(Report::new(ResourceStoreError::ArchiveQuotaExceeded {
                actual: next_total,
                limit: max_archive_bytes,
            }));
        }
        files
            .attempt(NodeFile::ResourceArchive, Op::Write, || {
                destination.write_all(&buffer[..read])
            })
            .change_context(ResourceStoreError::WriteArchive)?;
        hasher.update(&buffer[..read]);
        total = next_total;
    }
    files
        .attempt(NodeFile::ResourceArchive, Op::Sync, || {
            destination.sync_all()
        })
        .change_context(ResourceStoreError::WriteArchive)?;
    Ok((encode_hex(hasher.finalize().as_bytes()), total))
}

/// Non-security BLAKE3: records extracted-file consistency inside the admitted archive.
fn extract_archive(
    files: &NodeFiles,
    archive_path: &Path,
    content_root: &Path,
    limits: ResourceStoreLimits,
    buffer: &mut [u8],
    cancellation: &Cancellation,
) -> Result<(Vec<ResourceManifestEntry>, u64, u64), Report<ResourceStoreError>> {
    let file = files
        .attempt(NodeFile::ResourceArchive, Op::Open, || {
            fs::File::open(archive_path)
        })
        .change_context(ResourceStoreError::ReadArchive)?;
    // The staged copy is the node's own file: a fault reading it is a storage fault, whatever
    // the archive parser makes of the error it receives.
    let mut archive = TarArchive::new(files.reader(NodeFile::ResourceArchive, file));
    let archive_entries = archive
        .entries()
        .change_context(ResourceStoreError::InvalidArchive)?;
    let mut contents = BTreeMap::new();
    let mut extracted_bytes = 0_u64;
    let mut file_count = 0_u64;

    for entry in archive_entries {
        cancellation
            .check()
            .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
        let mut entry = entry.change_context(ResourceStoreError::InvalidArchive)?;
        let relative = sanitize_archive_path(
            &entry
                .path()
                .change_context(ResourceStoreError::InvalidArchive)?,
        )?;
        let manifest_path = relative
            .to_str()
            .ok_or_else(|| Report::new(ResourceStoreError::InvalidArchivePath))?
            .replace('\\', "/");
        if contents.contains_key(&manifest_path) {
            return Err(Report::new(ResourceStoreError::DuplicateArchivePath));
        }
        let output_path = content_root.join(&relative);
        let entry_type = entry.header().entry_type();
        if entry_type.is_dir() {
            if entry.size() != 0 {
                return Err(Report::new(ResourceStoreError::InvalidArchive));
            }
            files
                .attempt(NodeFile::ResourceDirectory, Op::Create, || {
                    fs::create_dir_all(&output_path)
                })
                .change_context(ResourceStoreError::CreateResourceDir)?;
            contents.insert(manifest_path, ResourceEntryContent::Directory);
            continue;
        }
        if !entry_type.is_file() {
            return Err(Report::new(ResourceStoreError::UnsupportedArchiveEntry));
        }

        let size = entry.size();
        let next_file_count = file_count.checked_add(1).ok_or_else(|| {
            Report::new(ResourceStoreError::FileCountQuotaExceeded {
                actual: u64::MAX,
                limit: limits.max_file_count,
            })
        })?;
        if next_file_count > limits.max_file_count {
            return Err(Report::new(ResourceStoreError::FileCountQuotaExceeded {
                actual: next_file_count,
                limit: limits.max_file_count,
            }));
        }
        let next_extracted_bytes = extracted_bytes.checked_add(size).ok_or_else(|| {
            Report::new(ResourceStoreError::ExtractedQuotaExceeded {
                actual: u64::MAX,
                limit: limits.max_extracted_bytes,
            })
        })?;
        if next_extracted_bytes > limits.max_extracted_bytes {
            return Err(Report::new(ResourceStoreError::ExtractedQuotaExceeded {
                actual: next_extracted_bytes,
                limit: limits.max_extracted_bytes,
            }));
        }

        if let Some(parent) = output_path.parent() {
            files
                .attempt(NodeFile::ResourceDirectory, Op::Create, || {
                    fs::create_dir_all(parent)
                })
                .change_context(ResourceStoreError::CreateResourceDir)?;
        }
        let mut output = files
            .attempt(NodeFile::ResourceContent, Op::Create, || {
                fs::File::create(&output_path)
            })
            .change_context(ResourceStoreError::CreateResourceDir)?;
        let mut hasher = Hasher::new();
        let mut remaining = size;
        while remaining != 0 {
            cancellation
                .check()
                .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
            let wanted = remaining.min(
                u64::try_from(buffer.len())
                    .assured("supported targets have a pointer width no larger than u64"),
            );
            let wanted = usize::try_from(wanted)
                .verified("the requested read is bounded by the buffer length");
            let read = entry
                .read(&mut buffer[..wanted])
                .change_context(ResourceStoreError::InvalidArchive)?;
            if read == 0 {
                return Err(Report::new(ResourceStoreError::ArchiveTruncated));
            }
            files
                .attempt(NodeFile::ResourceContent, Op::Write, || {
                    output.write_all(&buffer[..read])
                })
                .change_context(ResourceStoreError::CreateResourceDir)?;
            hasher.update(&buffer[..read]);
            remaining = remaining
                .checked_sub(
                    u64::try_from(read)
                        .assured("supported targets have a pointer width no larger than u64"),
                )
                .verified("the tar entry reader cannot return more bytes than requested");
        }
        files
            .attempt(NodeFile::ResourceContent, Op::Sync, || output.sync_all())
            .change_context(ResourceStoreError::CreateResourceDir)?;
        contents.insert(
            manifest_path,
            ResourceEntryContent::File {
                size,
                checksum: encode_hex(hasher.finalize().as_bytes()),
            },
        );
        file_count = next_file_count;
        extracted_bytes = next_extracted_bytes;
    }

    let entries = contents
        .into_iter()
        .map(|(path, content)| ResourceManifestEntry { path, content })
        .collect();
    Ok((entries, extracted_bytes, file_count))
}

fn sanitize_archive_path(path: &Path) -> Result<PathBuf, Report<ResourceStoreError>> {
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => clean.push(part),
            Component::CurDir => {}
            Component::RootDir | Component::ParentDir | Component::Prefix(_) => {
                return Err(Report::new(ResourceStoreError::InvalidArchivePath));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(Report::new(ResourceStoreError::InvalidArchivePath));
    }
    Ok(clean)
}

fn sync_directories_recursive(
    files: &NodeFiles,
    root: &Path,
    cancellation: &Cancellation,
) -> Result<(), Report<ResourceStoreError>> {
    let mut listing = files
        .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
            fs::read_dir(root)
        })
        .change_context(ResourceStoreError::ReadDirectory)?;
    while let Some(entry) = files
        .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
            listing.next().transpose()
        })
        .change_context(ResourceStoreError::ReadDirectory)?
    {
        cancellation
            .check()
            .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
        if files
            .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
                entry.file_type()
            })
            .change_context(ResourceStoreError::ReadDirectory)?
            .is_dir()
        {
            sync_directories_recursive(files, &entry.path(), cancellation)?;
        }
    }
    sync_directory(files, root)
}

fn sync_directory(files: &NodeFiles, path: &Path) -> Result<(), Report<ResourceStoreError>> {
    let directory = files
        .attempt(NodeFile::ResourceDirectory, Op::Open, || {
            fs::File::open(path)
        })
        .change_context(ResourceStoreError::WriteManifest)?;
    files
        .attempt(NodeFile::ResourceDirectory, Op::Sync, || {
            directory.sync_all()
        })
        .change_context(ResourceStoreError::WriteManifest)
}

fn cleanup_staging_paths(
    files: &NodeFiles,
    root: &Path,
    remaining_namespace_levels: u8,
    cancellation: &Cancellation,
) -> Result<(), Report<ResourceStoreError>> {
    let mut listing = files
        .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
            fs::read_dir(root)
        })
        .change_context(ResourceStoreError::ReadDirectory)?;
    while let Some(entry) = files
        .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
            listing.next().transpose()
        })
        .change_context(ResourceStoreError::ReadDirectory)?
    {
        cancellation
            .check()
            .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
        let file_type = files
            .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
                entry.file_type()
            })
            .change_context(ResourceStoreError::ReadDirectory)?;
        let path = entry.path();
        let is_staging = entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with('.') && name.ends_with(".staging"));
        if is_staging {
            remove_tree(files, &path, cancellation)?;
        } else if file_type.is_dir() && remaining_namespace_levels != 0 {
            let next_level = remaining_namespace_levels
                .checked_sub(1)
                .verified("the zero namespace-depth branch was handled above");
            cleanup_staging_paths(files, &path, next_level, cancellation)?;
        }
    }
    Ok(())
}

fn remove_resource_paths(
    files: &NodeFiles,
    install_root: &Path,
    staging_root: &Path,
    cancellation: &Cancellation,
) -> Result<(), Report<ResourceStoreError>> {
    if install_root.exists() {
        remove_tree(files, install_root, cancellation)?;
    }
    if staging_root.exists() {
        remove_tree(files, staging_root, cancellation)?;
    }
    Ok(())
}

fn remove_tree(
    files: &NodeFiles,
    root: &Path,
    cancellation: &Cancellation,
) -> Result<(), Report<ResourceStoreError>> {
    remove_tree_inner(files, root, Some(cancellation))
}

fn remove_tree_after_failure(
    files: &NodeFiles,
    root: &Path,
) -> Result<(), Report<ResourceStoreError>> {
    remove_tree_inner(files, root, None)
}

fn remove_tree_inner(
    files: &NodeFiles,
    root: &Path,
    cancellation: Option<&Cancellation>,
) -> Result<(), Report<ResourceStoreError>> {
    let metadata = files
        .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
            fs::symlink_metadata(root)
        })
        .change_context(ResourceStoreError::DeleteResourceDir)?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return files
            .attempt(NodeFile::ResourceContent, Op::Remove, || {
                fs::remove_file(root)
            })
            .change_context(ResourceStoreError::DeleteResourceDir);
    }
    let mut listing = files
        .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
            fs::read_dir(root)
        })
        .change_context(ResourceStoreError::DeleteResourceDir)?;
    while let Some(entry) = files
        .attempt(NodeFile::ResourceDirectory, Op::Inspect, || {
            listing.next().transpose()
        })
        .change_context(ResourceStoreError::DeleteResourceDir)?
    {
        if let Some(cancellation) = cancellation {
            cancellation
                .check()
                .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
        }
        remove_tree_inner(files, &entry.path(), cancellation)?;
    }
    files
        .attempt(NodeFile::ResourceDirectory, Op::Remove, || {
            fs::remove_dir(root)
        })
        .change_context(ResourceStoreError::DeleteResourceDir)
}

fn sanitize_relative_path(path: &str) -> Result<PathBuf, Report<ResourceStoreError>> {
    let candidate = Path::new(path);
    let mut clean = PathBuf::new();
    for component in candidate.components() {
        match component {
            Component::Normal(part) => clean.push(part),
            Component::CurDir => {}
            Component::RootDir | Component::ParentDir | Component::Prefix(_) => {
                return Err(Report::new(ResourceStoreError::InvalidResourcePath));
            }
        }
    }
    Ok(clean)
}

#[cfg(test)]
async fn copy_directory_recursive(
    source: &Path,
    destination: &Path,
) -> Result<(), Report<ResourceStoreError>> {
    tokio::fs::create_dir_all(destination)
        .await
        .map_err(|_| Report::new(ResourceStoreError::CreateResourceDir))?;
    let mut entries = tokio::fs::read_dir(source)
        .await
        .map_err(|_| Report::new(ResourceStoreError::ReadDirectory))?;
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|_| Report::new(ResourceStoreError::ReadDirectory))?
    {
        nervix_primitives::task::consume_budget().await;
        let source_path = entry.path();
        let destination_path = destination.join(entry.file_name());
        let file_type = entry
            .file_type()
            .await
            .map_err(|_| Report::new(ResourceStoreError::ReadDirectory))?;
        if file_type.is_dir() {
            Box::pin(copy_directory_recursive(&source_path, &destination_path)).await?;
        } else if file_type.is_file() {
            if let Some(parent) = destination_path.parent() {
                tokio::fs::create_dir_all(parent)
                    .await
                    .map_err(|_| Report::new(ResourceStoreError::CreateResourceDir))?;
            }
            tokio::fs::copy(&source_path, &destination_path)
                .await
                .map_err(|_| Report::new(ResourceStoreError::ReadFile))?;
        }
    }
    Ok(())
}

#[cfg(test)]
fn collect_manifest_entries(
    root: &Path,
    cancellation: &Cancellation,
) -> Result<Vec<ResourceManifestEntry>, Report<ResourceStoreError>> {
    let mut entries = Vec::new();
    collect_manifest_entries_recursive(root, root, &mut entries, cancellation)?;
    entries.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(entries)
}

#[cfg(test)]
fn collect_manifest_entries_recursive(
    root: &Path,
    current: &Path,
    entries: &mut Vec<ResourceManifestEntry>,
    cancellation: &Cancellation,
) -> Result<(), Report<ResourceStoreError>> {
    for entry in fs::read_dir(current).change_context(ResourceStoreError::ReadDirectory)? {
        // One directory entry is the bounded unit this work is cancelled between.
        cancellation
            .check()
            .map_err(|_| Report::new(ResourceStoreError::Cancelled))?;
        let entry = entry.change_context(ResourceStoreError::ReadDirectory)?;
        let path = entry.path();
        let file_type = entry
            .file_type()
            .change_context(ResourceStoreError::ReadDirectory)?;
        let relative = path
            .strip_prefix(root)
            .verified("the walk only yields entries below the root it started from")
            .to_string_lossy()
            .replace('\\', "/");
        if file_type.is_dir() {
            entries.push(ResourceManifestEntry {
                path: relative.clone(),
                content: ResourceEntryContent::Directory,
            });
            collect_manifest_entries_recursive(root, &path, entries, cancellation)?;
        } else if file_type.is_file() {
            let size = entry
                .metadata()
                .map_err(|_| Report::new(ResourceStoreError::ReadFile))?
                .len();
            entries.push(ResourceManifestEntry {
                path: relative,
                content: ResourceEntryContent::File {
                    size,
                    checksum: checksum_file(&path)?,
                },
            });
        }
    }
    Ok(())
}

#[cfg(test)]
fn checksum_file(path: &Path) -> Result<String, Report<ResourceStoreError>> {
    let mut file = fs::File::open(path).map_err(|_| Report::new(ResourceStoreError::ReadFile))?;
    let mut hasher = Hasher::new();
    let mut buffer = [0u8; 8192];
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|_| Report::new(ResourceStoreError::ReadFile))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    let hash = hasher.finalize();
    Ok(encode_hex(hash.as_bytes()))
}

#[cfg(test)]
async fn checksum_path(path: &Path) -> Result<String, Report<ResourceStoreError>> {
    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|_| Report::new(ResourceStoreError::ReadArchive))?;
    let mut hasher = Hasher::new();
    let mut buffer = [0u8; 8192];
    loop {
        nervix_primitives::task::consume_budget().await;
        let read = file
            .read(&mut buffer)
            .await
            .map_err(|_| Report::new(ResourceStoreError::ReadArchive))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    let hash = hasher.finalize();
    Ok(encode_hex(hash.as_bytes()))
}

/// Non-security BLAKE3: identifies controlled manifest content, not a signed statement.
fn manifest_checksum(
    entries: &[ResourceManifestEntry],
) -> Result<String, Report<ResourceStoreError>> {
    let bytes =
        serde_json::to_vec(entries).change_context(ResourceStoreError::SerializeManifest)?;
    let mut hasher = Hasher::new();
    hasher.update(&bytes);
    let hash = hasher.finalize();
    Ok(encode_hex(hash.as_bytes()))
}

/// A checksum's text: the lowercase hexadecimal digits of its bytes.
fn encode_hex(bytes: &[u8]) -> String {
    faster_hex::hex_string(bytes)
}

#[cfg(test)]
mod failure_tests;
#[cfg(test)]
mod layout_properties;
#[cfg(all(test, feature = "testing"))]
mod storage_fault_tests;
#[cfg(test)]
mod tests;
