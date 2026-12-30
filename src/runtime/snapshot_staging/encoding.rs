//! Bounded encoding into a staged output, and reads of a staged artifact at exact positions.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The bound, the cancellation, the checksum and the actual length of what one encoder
//!   writes, and the admitted reads of one section or one transfer chunk of a complete artifact.
//! - **Depends on.** The staged file and the executor's memory reservations.
//! - **Must not know.** Checkpoint shapes, graph placement, or restore authority.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::io::{self, Write};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_execution::{Cancellation, Executor};
use nervix_primitives::sync::Arc;

use super::{SnapshotStagingError, StagedArtifact};
use crate::node_files::{NodeFile, NodeFileOperation as Op, NodeFileReader};

/// What one encoder wrote and returned.
pub(crate) struct Encoded<T> {
    pub(super) length: u64,
    pub(super) result: T,
}

/// The one stretch of an encoder's bytes that its output keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct KeptStretch {
    /// How many bytes come before the first one that is kept.
    pub(super) before: u64,
    /// The most bytes that are kept from there on.
    pub(super) room: u64,
}

impl KeptStretch {
    /// The bytes of `unit`, which follows everything this was asked about before, that are kept.
    fn of<'u>(&mut self, unit: &'u [u8]) -> &'u [u8] {
        let length: u64 = unit.len().arch_into();
        let skipped = self.before.min(length);
        self.before = self
            .before
            .checked_sub(skipped)
            .verified("no more bytes are skipped than come before the kept ones");
        let reached = length
            .checked_sub(skipped)
            .verified("no more bytes are skipped than the unit holds");
        let kept = self.room.min(reached);
        self.room = self
            .room
            .checked_sub(kept)
            .verified("no more bytes are kept than there is room for");
        let start: usize = skipped.arch_into();
        let kept: usize = kept.arch_into();
        &unit[start..][..kept]
    }
}

/// Every writer call is split into bounded units even when the codec presents a large string.
pub(super) struct EncodingWriter<'a> {
    unit: usize,
    output: &'a mut dyn Write,
    /// The part of the bytes `output` takes, or all of them.
    kept: Option<KeptStretch>,
    /// Non-security BLAKE3: measures controlled staged artifact bytes, not their authenticity.
    hasher: Option<&'a mut blake3::Hasher>,
    cancellation: &'a Cancellation,
    maximum: u64,
    written: u64,
}

impl<'a> EncodingWriter<'a> {
    /// A writer of at most `maximum` bytes into `output`, one unit of `unit` bytes at a time, which
    /// `hasher` checksums as `output` takes them.
    ///
    /// Non-security BLAKE3: takes the checksum of the artifact these bytes are part of.
    pub(super) fn new(
        output: &'a mut dyn Write,
        unit: usize,
        hasher: Option<&'a mut blake3::Hasher>,
        maximum: u64,
        cancellation: &'a Cancellation,
    ) -> Self {
        Self {
            unit,
            output,
            kept: None,
            hasher,
            cancellation,
            maximum,
            written: 0,
        }
    }

    /// Hands the output only the bytes `kept` names, and counts the others.
    pub(super) fn keeping(mut self, kept: Option<KeptStretch>) -> Self {
        self.kept = kept;
        self
    }

    /// Runs `encode` and flushes what it wrote.
    pub(super) fn run<T>(
        mut self,
        encode: impl FnOnce(&mut dyn Write, &Cancellation) -> Result<T, Report<SnapshotStagingError>>,
    ) -> Result<Encoded<T>, Report<SnapshotStagingError>> {
        let cancellation = self.cancellation;
        cancellation
            .check()
            .change_context(SnapshotStagingError::Cancelled)?;
        let result = encode(&mut self, cancellation)?;
        self.flush()
            .map_err(Report::new)
            .change_context(SnapshotStagingError::Encode)?;
        cancellation
            .check()
            .change_context(SnapshotStagingError::Cancelled)?;
        Ok(Encoded {
            length: self.written,
            result,
        })
    }
}

impl Write for EncodingWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let length = u64::try_from(bytes.len()).map_err(io::Error::other)?;
        let written = self
            .written
            .checked_add(length)
            .ok_or_else(|| io::Error::other("artifact length exceeds address space"))?;
        if written > self.maximum {
            return Err(io::Error::other(
                "encoded artifact exceeds its admitted disk quota",
            ));
        }
        for unit in bytes.chunks(self.unit) {
            self.cancellation.check().map_err(io::Error::other)?;
            let unit = match &mut self.kept {
                Some(kept) => kept.of(unit),
                None => unit,
            };
            self.output.write_all(unit)?;
            if let Some(hasher) = &mut self.hasher {
                hasher.update(unit);
            }
        }
        self.written = written;
        Ok(bytes.len())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the retained admitted file writer flushes its fixed-size \
                                   buffer in its blocking call after cancellation is checked")
    )]
    fn flush(&mut self) -> io::Result<()> {
        self.cancellation.check().map_err(io::Error::other)?;
        self.output.flush()
    }
}

impl StagedArtifact {
    /// Read the `length` bytes at an exact position whole, charged to the bulk budget through
    /// `executor`, which may draw from its caller's allowance. The charge is the section's own
    /// bytes, taken before the read allocates them, and stays with the returned bytes.
    pub(crate) async fn read_section(
        artifact: Arc<Self>,
        executor: &Executor,
        position: u64,
        length: u64,
    ) -> Result<nervix_execution::ChargedBytes, Report<SnapshotStagingError>> {
        use std::io::Read as _;

        artifact.contains(position, length)?;
        let size: usize = length.arch_into();
        let charge = executor
            .reserve(nervix_execution::MemoryClass::Bulk, length.max(1))
            .await
            .change_context(SnapshotStagingError::Admission)?;
        let block_bytes: usize = executor.limits().bulk_chunk_bytes.as_u64().arch_into();
        executor
            .run_blocking(charge, move |charge, cancellation| {
                let mut file = artifact.open_at(position)?;
                let mut bytes = vec![0_u8; size];
                for block in bytes.chunks_mut(block_bytes) {
                    cancellation
                        .check()
                        .change_context(SnapshotStagingError::Cancelled)?;
                    file.read_exact(block)
                        .map_err(Report::new)
                        .change_context(SnapshotStagingError::Read)?;
                }
                Ok::<_, Report<SnapshotStagingError>>(nervix_execution::ChargedBytes::from_owned(
                    bytes, charge,
                ))
            })
            .await
            .change_context(SnapshotStagingError::Execution)?
    }

    /// Refuses a read of `length` bytes at `position` that the artifact does not hold whole.
    fn contains(&self, position: u64, length: u64) -> Result<(), Report<SnapshotStagingError>> {
        match position.checked_add(length) {
            Some(end) if end <= self.length => Ok(()),
            _ => Err(Report::new(SnapshotStagingError::Window {
                position,
                length,
                artifact_length: self.length,
            })),
        }
    }

    /// The artifact's file, opened to read from `position` in the caller's blocking job. Every
    /// read and seek of it is a node-owned file operation, so a fault of the staging disk reaches
    /// the node's owner.
    pub(crate) fn open_at(
        &self,
        position: u64,
    ) -> Result<NodeFileReader<std::fs::File>, Report<SnapshotStagingError>> {
        use std::io::{Seek as _, SeekFrom};

        let file = self
            .files
            .attempt(NodeFile::StagedArtifact, Op::Open, || {
                std::fs::File::open(self.path())
            })
            .map_err(Report::new)
            .change_context(SnapshotStagingError::Read)?;
        let mut reader = self.files.reader(NodeFile::StagedArtifact, file);
        reader
            .seek(SeekFrom::Start(position))
            .map_err(Report::new)
            .change_context(SnapshotStagingError::Read)?;
        Ok(reader)
    }

    /// Read at most one transfer chunk at an exact position. The reservation covers the read
    /// buffer and its outgoing transport copy and stays with the returned bytes.
    pub(crate) async fn read_window(
        artifact: Arc<Self>,
        position: u64,
        length: u64,
    ) -> Result<nervix_execution::ChargedBytes, Report<SnapshotStagingError>> {
        use std::io::Read as _;

        if length > artifact.executor.limits().bulk_chunk_bytes.as_u64() {
            return Err(Report::new(SnapshotStagingError::Window {
                position,
                length,
                artifact_length: artifact.length,
            }));
        }
        artifact.contains(position, length)?;
        let working = length
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(1))
            .verified("the validated window is capped at the node's bulk chunk size");
        let executor = artifact.executor.clone();
        let charge = executor
            .reserve(nervix_execution::MemoryClass::Bulk, working)
            .await
            .change_context(SnapshotStagingError::Admission)?;
        executor
            .run_blocking(charge, move |charge, cancellation| {
                cancellation
                    .check()
                    .change_context(SnapshotStagingError::Cancelled)?;
                let mut file = artifact.open_at(position)?;
                let mut read = || -> io::Result<Vec<u8>> {
                    let mut bytes = vec![0; usize::try_from(length).map_err(io::Error::other)?];
                    file.read_exact(&mut bytes)?;
                    Ok(bytes)
                };
                let bytes = read()
                    .map_err(Report::new)
                    .change_context(SnapshotStagingError::Read)?;
                Ok::<_, Report<SnapshotStagingError>>(nervix_execution::ChargedBytes::from_owned(
                    bytes, charge,
                ))
            })
            .await
            .change_context(SnapshotStagingError::Execution)?
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_execution::{ChargedBytes, ExecutionConfig, Executor, MemoryClass, Reservation};

    use super::*;
    use crate::runtime::snapshot_staging::{
        SnapshotStaging, SnapshotStagingLimits, StagedSnapshotWriter,
    };

    impl StagedSnapshotWriter {
        pub(crate) fn encoding_test_executor(bulk_chunk_bytes: ubyte::ByteUnit) -> Executor {
            let mut config = ExecutionConfig::default();
            config.limits.bulk_chunk_bytes = bulk_chunk_bytes;
            Executor::new(config).assured("the staging buffer test's limits validate")
        }

        pub(crate) async fn assert_staging_encoding_charge(
            executor: &Executor,
            charge: Reservation,
            expected: u64,
        ) {
            let directory = tempfile::tempdir().assured("the staging directory opens");
            let staging = SnapshotStaging::new(
                directory.path().to_path_buf(),
                executor.clone(),
                SnapshotStagingLimits::default(),
            );
            let writer = staging
                .stage(64)
                .await
                .assured("the staging file opens while the encoding charge is held");
            let observer = executor.clone();
            let (_, reserved) = writer
                .encode_artifact_with_result(charge, move |output, _| {
                    let reserved = observer.memory(MemoryClass::Bulk).reserved_bytes;
                    output
                        .write_all(b"state")
                        .change_context(SnapshotStagingError::Encode)?;
                    Ok(reserved)
                })
                .await
                .assured("the staged encoding job finishes");
            assert_eq!(reserved, expected, "bulk bytes held by the encoding job");
            assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
        }
    }

    #[nervix_primitives::test]
    async fn a_staging_chunk_is_written_without_waiting_behind_a_queued_charge() {
        use futures_util::FutureExt as _;

        let directory = tempfile::tempdir().assured("the staging directory opens");
        let executor = Executor::default();
        let staging = SnapshotStaging::new(
            directory.path().to_path_buf(),
            executor.clone(),
            SnapshotStagingLimits::default(),
        );
        let mut writer = staging.stage(4096).await.assured("disk quota is available");
        let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
        let held = executor
            .try_reserve(MemoryClass::Bulk, capacity - 8192)
            .assured("the fixture leaves room for its chunk");
        let chunk = executor
            .try_charge_owned(MemoryClass::Bulk, vec![7; 4096])
            .assured("the received chunk fits");
        let waiting = executor.reserve(MemoryClass::Bulk, 8192);
        let mut waiting = std::pin::pin!(waiting);
        assert!(waiting.as_mut().now_or_never().is_none());
        // The write takes no charge of its own beside the chunk's, so it never waits behind the
        // queued charge, which needs the room the chunk holds.
        writer
            .write_chunk(chunk)
            .await
            .assured("the chunk is written without waiting for room");
        let admitted = waiting
            .await
            .assured("the written chunk gave its charge back");
        drop(admitted);
        drop(held);
        assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
    }

    #[nervix_primitives::test]
    async fn streamed_artifacts_keep_exact_length_digest_and_bounded_read_charges() {
        let directory = tempfile::tempdir().assured("the staging directory opens");
        let executor = Executor::new(ExecutionConfig::default()).assured("default limits validate");
        let staging = SnapshotStaging::new(
            directory.path().to_path_buf(),
            executor.clone(),
            SnapshotStagingLimits::default(),
        );
        let writer = staging
            .stage(4 * 1024 * 1024)
            .await
            .assured("disk quota is available");
        let charge = executor
            .reserve(MemoryClass::Bulk, 2 * 1024 * 1024)
            .await
            .assured("the fixed working set is available");
        let (artifact, revision) = writer
            .encode_artifact_with_result(charge, |output, cancellation| {
                let block = vec![71; 64 * 1024];
                for _ in 0..48 {
                    cancellation
                        .check()
                        .change_context(SnapshotStagingError::Cancelled)?;
                    output
                        .write_all(&block)
                        .map_err(Report::new)
                        .change_context(SnapshotStagingError::Encode)?;
                }
                output
                    .flush()
                    .map_err(Report::new)
                    .change_context(SnapshotStagingError::Encode)?;
                Ok(37_u64)
            })
            .await
            .assured("encoding finishes under its admitted quota");
        let artifact = Arc::new(artifact);
        assert_eq!(revision, 37);
        assert_eq!(artifact.length(), 3 * 1024 * 1024);
        assert_eq!(
            artifact.digest(),
            *blake3::hash(&vec![71; 3 * 1024 * 1024]).as_bytes()
        );
        assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
        let chunk = StagedArtifact::read_window(artifact.clone(), 64 * 1024, 64 * 1024)
            .await
            .assured("one bounded window reads");
        assert_eq!(chunk.as_ref(), &vec![71; 64 * 1024]);
        assert_eq!(
            executor.snapshot().bulk_memory.reserved_bytes,
            128 * 1024 + 1
        );
        drop(chunk);
        assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
        for (position, length) in [(artifact.length(), 1), (0, 64 * 1024 + 1), (u64::MAX, 1)] {
            let failure = StagedArtifact::read_window(artifact.clone(), position, length)
                .await
                .err()
                .assured("a window outside the artifact is refused");
            assert!(matches!(
                failure.current_context(),
                SnapshotStagingError::Window { position: actual_position, length: actual_length, artifact_length }
                    if *actual_position == position && *actual_length == length && *artifact_length == artifact.length()
            ));
        }
    }

    /// A section longer than one chunk reads whole from its exact position, under a charge of
    /// exactly its own bytes, which a share of no more than those bytes grants.
    #[nervix_primitives::test]
    async fn a_section_reads_whole_under_a_charge_of_exactly_its_bytes() {
        let directory = tempfile::tempdir().assured("the staging directory opens");
        let executor = Executor::new(ExecutionConfig::default()).assured("default limits validate");
        let staging = SnapshotStaging::new(
            directory.path().to_path_buf(),
            executor.clone(),
            SnapshotStagingLimits::default(),
        );
        let written = (0..400_000_u32)
            .flat_map(u32::to_le_bytes)
            .collect::<Vec<_>>();
        let length = u64::try_from(written.len()).assured("a small artifact's length fits 64 bits");
        let writer = staging
            .stage(length)
            .await
            .assured("disk quota is available");
        let charge = executor
            .reserve(MemoryClass::Bulk, length)
            .await
            .assured("the encoded bytes are admitted");
        let encoded = written.clone();
        let artifact = writer
            .encode_artifact(charge, move |output, _cancellation| {
                output
                    .write_all(&encoded)
                    .map_err(Report::new)
                    .change_context(SnapshotStagingError::Encode)
            })
            .await
            .assured("encoding finishes under its admitted quota");
        let artifact = Arc::new(artifact);
        let chunk = executor.limits().bulk_chunk_bytes.as_u64();
        let chunk_length = usize::try_from(chunk).assured("a chunk is addressable");
        for (position, length) in [
            (0, length),
            (1, 3 * chunk),
            (chunk, 2 * chunk + 17),
            (5, 100),
            (length, 0),
        ] {
            let share = executor
                .reserve_allowance(MemoryClass::Bulk, length.max(1))
                .await
                .assured("the section's share is admitted");
            let read = StagedArtifact::read_section(artifact.clone(), &share, position, length)
                .await
                .assured("the section reads within a share of its own bytes");
            let start = usize::try_from(position).assured("a test position is addressable");
            let end = start
                .checked_add(usize::try_from(length).assured("a test length is addressable"))
                .assured("a test section is addressable");
            assert_eq!(read.as_ref(), &written[start..end]);
            assert_eq!(
                executor.memory(MemoryClass::Bulk).reserved_bytes,
                length.max(1),
                "the section holds its share and nothing beside it"
            );
            drop((share, read));
            assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
        }
        assert!(written.len() > 4 * chunk_length, "sections span chunks");
        for (position, length) in [(length, 1), (0, length + 1), (u64::MAX, 1)] {
            let failure =
                StagedArtifact::read_section(artifact.clone(), &executor, position, length)
                    .await
                    .err()
                    .assured("a section outside the artifact is refused");
            assert!(matches!(
                failure.current_context(),
                SnapshotStagingError::Window { position: refused, .. } if *refused == position
            ));
        }
        assert_eq!(
            executor.memory(MemoryClass::Bulk).reserved_bytes,
            0,
            "a refused section charges nothing"
        );
    }

    #[nervix_primitives::test]
    async fn failed_encoding_returns_disk_and_memory_admission() {
        let directory = tempfile::tempdir().assured("the staging directory opens");
        let executor = Executor::new(ExecutionConfig::default()).assured("default limits validate");
        let staging = SnapshotStaging::new(
            directory.path().to_path_buf(),
            executor.clone(),
            SnapshotStagingLimits {
                staging_bytes: 1024 * 1024,
            },
        );
        let writer = staging
            .stage(10)
            .await
            .assured("the first artifact owns the disk quota");
        let charge = executor
            .reserve(MemoryClass::Bulk, 64 * 1024)
            .await
            .assured("encoding is admitted");
        let error = writer
            .encode_artifact(charge, |output, _cancellation| {
                output
                    .write_all(&[5; 11])
                    .map_err(Report::new)
                    .change_context(SnapshotStagingError::Encode)
            })
            .await
            .err()
            .assured("output beyond the admitted disk bound fails");
        assert!(matches!(
            error.current_context(),
            SnapshotStagingError::Encode
        ));
        assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
        let mut writer = staging
            .reserve_now(10)
            .assured("ten bytes are a possible size")
            .assured("the failed artifact returned its disk quota")
            .open()
            .await
            .assured("the staging file opens");
        let charge = executor
            .reserve(MemoryClass::Bulk, 1)
            .await
            .assured("the chunk is charged");
        writer
            .write_chunk(ChargedBytes::from_owned(vec![1], charge))
            .await
            .assured("the writer has started");
        let charge = executor
            .reserve(MemoryClass::Bulk, 64 * 1024)
            .await
            .assured("encoding is admitted");
        let error = writer
            .encode_artifact(charge, |_output, _cancellation| Ok(()))
            .await
            .err()
            .assured("encoding requires a fresh artifact");
        assert!(matches!(
            error.current_context(),
            SnapshotStagingError::LengthMismatch {
                actual: 1,
                declared: 0
            }
        ));
        assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
    }

    #[nervix_primitives::test]
    async fn cancelled_encoding_keeps_its_disk_and_memory_until_the_job_exits() {
        let directory = tempfile::tempdir().assured("the staging directory opens");
        let executor = Executor::new(ExecutionConfig::default()).assured("default limits validate");
        let staging = SnapshotStaging::new(
            directory.path().to_path_buf(),
            executor.clone(),
            SnapshotStagingLimits {
                staging_bytes: 1024 * 1024,
            },
        );
        let writer = staging
            .stage(10)
            .await
            .assured("one artifact owns the disk quota");
        let charge = executor
            .reserve(MemoryClass::Bulk, 2 * 1024 * 1024)
            .await
            .assured("the fixed working set is admitted");
        let (started, running) = nervix_primitives::sync::oneshot::channel();
        let (release, paused) = nervix_primitives::sync::blocking::mpsc::channel();
        let task = nervix_primitives::task::spawn(async move {
            writer
                .encode_artifact(charge, move |_output, cancellation| {
                    started
                        .send(())
                        .assured("the harness holds the start receiver");
                    paused
                        .recv()
                        .assured("the harness releases this bounded test unit");
                    cancellation
                        .check()
                        .change_context(SnapshotStagingError::Cancelled)
                })
                .await
        });
        running
            .await
            .assured("the encoding job owns its quota and memory");
        task.abort();
        assert!(task.await.is_err(), "the encoding future was cancelled");
        assert_eq!(
            executor.snapshot().bulk_memory.reserved_bytes,
            2 * 1024 * 1024
        );
        assert!(
            staging
                .reserve_now(10)
                .assured("ten bytes are a possible size")
                .is_none(),
            "the paused job retains the disk quota"
        );
        release
            .send(())
            .assured("the admitted job holds the release receiver");
        let writer = staging
            .stage(10)
            .await
            .assured("the cancelled job returns its disk quota on exit");
        assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
        drop(writer);
        assert_eq!(
            std::fs::read_dir(directory.path())
                .assured("the directory exists")
                .count(),
            0
        );
    }
}
