//! What a node assembles before it is served or stored, written in order into a destination: one
//! file of the staging area, inside room its operation already holds, a count of what the file
//! would hold, or an output that takes the same bytes strictly in order.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Where the next bytes go, a slot left for what is known only later, the bounded
//!   storage jobs of one file, and the length and digest the finished file is accepted by.
//! - **Depends on.** The room the file was given, the node's file boundary, the executor that
//!   admits its storage jobs, and the chunks the interconnect's streams hand out.
//! - **Must not know.** What the file holds, or whether more room could be had for it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    future::Future,
    io::{self, BufWriter, Seek as _, SeekFrom, Write},
    os::unix::fs::FileExt as _,
};

use arch_into::ArchInto as _;
/// Non-security BLAKE3: staged artifact digests check content; the selected owner scopes it.
use blake3::Hasher;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Cancellation, ChargedBytes, Executor, MemoryClass, Reservation};
use nervix_interconnect::ReceivedChunk;
use nervix_staging_room::HeldRoom;

use super::{
    SnapshotStagingError, StagedArtifact, StagedSnapshot,
    encoding::{Encoded, EncodingWriter, KeptStretch},
    room::file_blocks,
};
use crate::node_files::{NodeFile, NodeFileOperation as Op, NodeFileWriter, NodeFiles};

/// Bytes that something already pays for, so writing them waits for no memory: a charge of their
/// own, or the receive window of the stream they arrived on.
pub(crate) trait AdmittedBytes: AsRef<[u8]> + Send + Sync + 'static {}

impl AdmittedBytes for ChargedBytes {}

impl AdmittedBytes for ReceivedChunk {}

/// Where a writer's bytes go.
///
/// The same assembly runs into a file, into a count that tells its operation how much room the file
/// needs, or into an output that keeps the bytes elsewhere, so none of them ever disagree.
pub(crate) trait StagedDestination: Sized + Send + 'static {
    /// What the complete output is.
    type Finished: Send + 'static;

    /// Refuses bytes that would end at `end`, past the most the destination may hold.
    fn admit_end(&self, end: u64) -> Result<(), Report<SnapshotStagingError>>;

    /// Takes `bytes` at `position`. The step takes no charge beside what already pays for `bytes`,
    /// so it never waits for memory while it holds them.
    fn write_at(
        &mut self,
        position: u64,
        bytes: impl AdmittedBytes,
    ) -> impl Future<Output = Result<(), Report<SnapshotStagingError>>> + Send;

    /// Told once a part is written after what follows it.
    fn left_order(&mut self);

    /// Completes the output at `length` bytes, charging what that takes through `executor`, which
    /// may draw from its caller's allowance.
    fn finish(
        self,
        executor: &Executor,
        length: u64,
    ) -> impl Future<Output = Result<Self::Finished, Report<SnapshotStagingError>>> + Send;
}

/// A destination an encoder can write straight into, from inside the job that encodes.
pub(crate) trait EncodingDestination: StagedDestination {
    /// The executor that admits the destination's jobs.
    fn executor(&self) -> &Executor;

    /// Runs `encode` in one admitted storage job under `charge`, taking at most `maximum` bytes
    /// from `position`, and answers how many it wrote beside what it returned.
    fn encode_at<T: Send + 'static>(
        &mut self,
        position: u64,
        maximum: u64,
        charge: Reservation,
        encode: impl FnOnce(&mut dyn Write, &Cancellation) -> Result<T, Report<SnapshotStagingError>>
        + Send
        + 'static,
    ) -> impl Future<Output = Result<Encoded<T>, Report<SnapshotStagingError>>> + Send;
}

/// One transfer or artifact being written in order into its destination.
pub(crate) struct StagedSnapshotWriter<D = StagedFileOutput> {
    /// Where the next bytes go: what the output holds so far.
    written: u64,
    destination: D,
}

/// A part of an output whose bytes are known only once what follows them was written.
#[derive(Debug)]
pub(crate) struct StagedSlot {
    position: u64,
    length: u64,
}

impl<D: StagedDestination> StagedSnapshotWriter<D> {
    /// A writer that starts `destination`'s output.
    pub(super) fn writing_to(destination: D) -> Self {
        Self {
            written: 0,
            destination,
        }
    }

    /// What the output holds so far, its open slots included.
    pub(crate) fn written(&self) -> u64 {
        self.written
    }

    /// Where `length` more bytes end, refusing bytes past the most the output may hold.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the destination compares one end with the most it may hold; each \
                      destination's own body remains analyzed"
        )
    )]
    fn end_of(&self, length: u64) -> Result<u64, Report<SnapshotStagingError>> {
        let Some(end) = self.written.checked_add(length) else {
            return Err(Report::new(SnapshotStagingError::Unaddressable));
        };
        self.destination.admit_end(end)?;
        Ok(end)
    }

    /// Write one already-admitted chunk behind the bytes before it, refusing bytes past the length
    /// the source declared.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the destination takes one admitted chunk without a charge of its own; each \
                      destination's own body remains analyzed"
        )
    )]
    pub(crate) async fn write_chunk(
        &mut self,
        chunk: impl AdmittedBytes,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let length = chunk.as_ref().len();
        if length == 0 {
            return Ok(());
        }
        let end = self.end_of(length.arch_into())?;
        self.destination.write_at(self.written, chunk).await?;
        self.written = end;
        Ok(())
    }

    /// Leaves room for `length` bytes behind the bytes before it, such as a header that counts what
    /// follows. [`Self::fill_slot`] writes them.
    pub(crate) fn leave_slot(
        &mut self,
        length: u64,
    ) -> Result<StagedSlot, Report<SnapshotStagingError>> {
        let position = self.written;
        self.written = self.end_of(length)?;
        self.destination.left_order();
        Ok(StagedSlot { position, length })
    }

    /// Writes the bytes `slot` was left for, which are exactly as many as it has room for.
    pub(crate) async fn fill_slot(
        &mut self,
        slot: StagedSlot,
        bytes: ChargedBytes,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let length: u64 = bytes.len().arch_into();
        if length != slot.length {
            return Err(Report::new(SnapshotStagingError::LengthMismatch {
                actual: length,
                declared: slot.length,
            }));
        }
        self.destination.write_at(slot.position, bytes).await
    }

    /// Completes an output its operation assembled within a bound: a file is synchronized, sealed
    /// with the digest of what it holds, and gives back the room it did not need.
    ///
    /// A file with a slot is read once for its digest, one chunk at a time charged through
    /// `executor`, which may draw from its caller's allowance.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the destination completes one output under its caller's \
                                   allowance; each destination's own body remains analyzed")
    )]
    pub(crate) async fn finish_written(
        self,
        executor: &Executor,
    ) -> Result<D::Finished, Report<SnapshotStagingError>> {
        self.destination.finish(executor, self.written).await
    }
}

impl<D: EncodingDestination> StagedSnapshotWriter<D> {
    /// Encodes the next part of the output, of at most `maximum` bytes, straight behind the bytes
    /// before it. The supplied reservation and anything the encoder retains stay owned by the job
    /// until the part is written.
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
    ) -> Result<T, Report<SnapshotStagingError>> {
        let encoded = self
            .destination
            .encode_at(self.written, maximum, charge, encode)
            .await?;
        self.written = self.end_of(encoded.length)?;
        Ok(encoded.result)
    }

    /// Encode directly into a fresh output and complete it. The declared length bounds disk
    /// consumption; the finished artifact carries the actual length. The supplied reservation and
    /// anything the encoder retains stay owned by the job until encoding finishes.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller encodes through a quota-owned cancellable writer inside the \
                      admitted storage job while retaining its memory reservation"
        )
    )]
    pub(crate) async fn encode_artifact(
        self,
        charge: Reservation,
        encode: impl FnOnce(&mut dyn Write, &Cancellation) -> Result<(), Report<SnapshotStagingError>>
        + Send
        + 'static,
    ) -> Result<D::Finished, Report<SnapshotStagingError>> {
        self.encode_artifact_with_result(charge, encode)
            .await
            .map(|(artifact, ())| artifact)
    }

    /// Encode an artifact while returning small metadata observed during the same source read.
    /// The metadata is published only after the staged bytes have been synchronized.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a cancellable encoder and a retained \
                                   reservation to the admitted storage job")
    )]
    pub(crate) async fn encode_artifact_with_result<T: Send + 'static>(
        mut self,
        charge: Reservation,
        encode: impl FnOnce(&mut dyn Write, &Cancellation) -> Result<T, Report<SnapshotStagingError>>
        + Send
        + 'static,
    ) -> Result<(D::Finished, T), Report<SnapshotStagingError>> {
        if self.written != 0 {
            return Err(Report::new(SnapshotStagingError::LengthMismatch {
                actual: self.written,
                declared: 0,
            }));
        }
        // A file encoded in one pass was hashed as it was written, so completing it takes no memory
        // and draws on no allowance.
        let executor = self.destination.executor().clone();
        let result = self.encode(u64::MAX, charge, encode).await?;
        let finished = self.finish_written(&executor).await?;
        Ok((finished, result))
    }
}

/// Writes into one file of the staging area, within the room it was given.
pub(crate) struct StagedFileOutput {
    open: Option<OpenFile>,
    /// The most the file may hold, which is the room it was given.
    declared: u64,
    executor: Executor,
    files: NodeFiles,
}

/// A file and the room it takes. They move together through every storage job, so the room is
/// given back only once the file is gone.
#[derive(Debug)]
pub(super) struct StagedFile {
    pub(super) file: tempfile::NamedTempFile,
    /// Declared behind the file, which is therefore removed before its room is given back.
    pub(super) room: HeldRoom,
}

/// `file` behind one buffer of `buffer_bytes`, which its caller's storage job is charged for, from
/// `position` on.
pub(super) fn buffered_from<'f>(
    file: &'f mut tempfile::NamedTempFile,
    files: &NodeFiles,
    position: u64,
    buffer_bytes: u64,
) -> Result<BufWriter<NodeFileWriter<&'f mut std::fs::File>>, Report<SnapshotStagingError>> {
    let file = file.as_file_mut();
    files
        .attempt(NodeFile::StagedArtifact, Op::Seek, || {
            file.seek(SeekFrom::Start(position))
        })
        .map_err(Report::new)
        .change_context(SnapshotStagingError::Encode)?;
    let buffer = usize::try_from(buffer_bytes)
        .assured("the validated bulk chunk fits the node address width");
    Ok(BufWriter::with_capacity(
        buffer,
        files.writer(NodeFile::StagedArtifact, file),
    ))
}

/// A staged file that still changes.
struct OpenFile {
    digest: Digesting,
    staged: StagedFile,
}

/// How the digest of a file that still changes is found.
enum Digesting {
    /// Every byte so far was hashed as it was written, in order.
    AsWritten(Box<Hasher>),
    /// A part of the file is written after what follows it, or could not be written whole. The
    /// complete file is read once for its digest.
    WhenComplete,
}

/// A file that failed or finished a storage job, returned with the outcome so its writer keeps it.
struct Returned<T> {
    open: OpenFile,
    result: Result<T, Report<SnapshotStagingError>>,
}

/// A file that is complete on disk.
struct Complete {
    staged: StagedFile,
    digest: [u8; 32],
}

impl StagedSnapshotWriter {
    /// The buffer a caller accounts for in the reservation it hands to an encoding job.
    /// The job uses the same resolved size when it allocates the buffer.
    pub(crate) fn encoding_buffer_bytes(executor: &Executor) -> u64 {
        executor.limits().bulk_chunk_bytes.as_u64()
    }

    /// Refuses a file that does not hold exactly the length its source declared.
    fn holds_declared(&self) -> Result<(), Report<SnapshotStagingError>> {
        let declared = self.destination.declared;
        if self.written != declared {
            return Err(Report::new(SnapshotStagingError::LengthMismatch {
                actual: self.written,
                declared,
            }));
        }
        Ok(())
    }

    /// Synchronize the staged file and accept it only when it is exactly what its source declared.
    ///
    /// A truncated or corrupted transfer fails here, before anything reads it, so a partial
    /// generation never reaches the state it would have replaced.
    pub(in crate::runtime) async fn finish(
        self,
        digest: [u8; 32],
    ) -> Result<StagedSnapshot, Report<SnapshotStagingError>> {
        self.holds_declared()?;
        let file = self.destination;
        let executor = file.executor.clone();
        let files = file.files.clone();
        let complete = file.complete(&executor, self.written, Some(digest)).await?;
        Ok(StagedSnapshot::new(
            complete.staged,
            self.written,
            executor,
            files,
        ))
    }

    /// Synchronize a staged artifact this node wrote whole, exactly as long as it declared, and
    /// seal it with the digest of what was written. There is no source digest to verify against:
    /// the artifact is exactly the bytes this node wrote, and its digest is what later readers
    /// check it by.
    pub(crate) async fn finish_artifact(
        self,
    ) -> Result<StagedArtifact, Report<SnapshotStagingError>> {
        self.holds_declared()?;
        let executor = self.destination.executor.clone();
        self.finish_written(&executor).await
    }
}

#[cfg(all(test, feature = "testing"))]
impl StagedSnapshotWriter {
    /// Goes on in `file` under the path of its own staging file, which still ends with the writer,
    /// so a test meets what a real device answers.
    pub(super) fn go_on_in(&mut self, file: std::fs::File) {
        let mut open = self
            .destination
            .take_open()
            .assured("a writer has its file between two steps");
        let (_, path) = open.staged.file.into_parts();
        open.staged.file = tempfile::NamedTempFile::from_parts(file, path);
        self.destination.open = Some(open);
    }
}

impl StagedDestination for StagedFileOutput {
    type Finished = StagedArtifact;

    fn admit_end(&self, end: u64) -> Result<(), Report<SnapshotStagingError>> {
        if end > self.declared {
            return Err(Report::new(SnapshotStagingError::LengthMismatch {
                actual: end,
                declared: self.declared,
            }));
        }
        Ok(())
    }

    async fn write_at(
        &mut self,
        position: u64,
        bytes: impl AdmittedBytes,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let reservation = self.executor.charge_nothing(MemoryClass::Bulk);
        self.run(reservation, move |open, files, cancellation| {
            open.write_at(files, position, bytes.as_ref(), cancellation)
        })
        .await
    }

    fn left_order(&mut self) {
        if let Some(open) = &mut self.open {
            open.digest = Digesting::WhenComplete;
        }
    }

    async fn finish(
        self,
        executor: &Executor,
        length: u64,
    ) -> Result<StagedArtifact, Report<SnapshotStagingError>> {
        let staging_executor = self.executor.clone();
        let files = self.files.clone();
        let complete = self.complete(executor, length, None).await?;
        Ok(StagedArtifact::new(
            complete.staged,
            length,
            complete.digest,
            staging_executor,
            files,
        ))
    }
}

impl EncodingDestination for StagedFileOutput {
    fn executor(&self) -> &Executor {
        &self.executor
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a cancellable encoder and a retained \
                                   reservation to the admitted storage job")
    )]
    async fn encode_at<T: Send + 'static>(
        &mut self,
        position: u64,
        maximum: u64,
        charge: Reservation,
        encode: impl FnOnce(&mut dyn Write, &Cancellation) -> Result<T, Report<SnapshotStagingError>>
        + Send
        + 'static,
    ) -> Result<Encoded<T>, Report<SnapshotStagingError>> {
        let room = self
            .declared
            .checked_sub(position)
            .verified("a writer never passes the room its file was given");
        self.encode_into(position, None, maximum.min(room), charge, encode)
            .await
    }
}

impl StagedFileOutput {
    /// An output into the fresh file `staged`, which may hold at most `declared` bytes.
    /// Non-security BLAKE3: starts a checksum for the selected snapshot or artifact.
    pub(super) fn new(
        staged: StagedFile,
        declared: u64,
        executor: Executor,
        files: NodeFiles,
    ) -> Self {
        Self {
            open: Some(OpenFile {
                digest: Digesting::AsWritten(Box::new(Hasher::new())),
                staged,
            }),
            declared,
            executor,
            files,
        }
    }

    /// Runs `encode` in one admitted storage job under `charge`, taking at most `maximum` bytes from
    /// it, and writes them into the file from `position` on, or only those `kept` names.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a cancellable encoder and a retained \
                                   reservation to the admitted storage job")
    )]
    pub(super) async fn encode_into<T: Send + 'static>(
        &mut self,
        position: u64,
        kept: Option<KeptStretch>,
        maximum: u64,
        charge: Reservation,
        encode: impl FnOnce(&mut dyn Write, &Cancellation) -> Result<T, Report<SnapshotStagingError>>
        + Send
        + 'static,
    ) -> Result<Encoded<T>, Report<SnapshotStagingError>> {
        let buffer_bytes = StagedSnapshotWriter::encoding_buffer_bytes(&self.executor);
        self.run(charge, move |open, files, cancellation| {
            let mut buffered = buffered_from(&mut open.staged.file, files, position, buffer_bytes)?;
            let unit = buffered.capacity();
            let hasher = match &mut open.digest {
                Digesting::AsWritten(hasher) => Some(hasher.as_mut()),
                Digesting::WhenComplete => None,
            };
            EncodingWriter::new(&mut buffered, unit, hasher, maximum, cancellation)
                .keeping(kept)
                .run(encode)
        })
        .await
    }

    /// The file, which a storage job that never came back took with it.
    fn take_open(&mut self) -> Result<OpenFile, Report<SnapshotStagingError>> {
        self.open
            .take()
            .ok_or_else(|| Report::new(SnapshotStagingError::Execution))
    }

    /// Runs one storage job on the file under `charge` and takes the file back from it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "each caller runs one bounded cancellable step of its own \
                                   staging file in the admitted storage job")
    )]
    async fn run<T: Send + 'static>(
        &mut self,
        charge: Reservation,
        step: impl FnOnce(
            &mut OpenFile,
            &NodeFiles,
            &Cancellation,
        ) -> Result<T, Report<SnapshotStagingError>>
        + Send
        + 'static,
    ) -> Result<T, Report<SnapshotStagingError>> {
        let mut open = self.take_open()?;
        let files = self.files.clone();
        let returned = self
            .executor
            .run_blocking(charge, move |_charge, cancellation| {
                let result = step(&mut open, &files, cancellation);
                if result.is_err() {
                    // A step that failed may have hashed bytes that are no part of the file.
                    open.digest = Digesting::WhenComplete;
                }
                Returned { open, result }
            })
            .await
            .change_context(SnapshotStagingError::Execution)?;
        self.open = Some(returned.open);
        returned.result
    }

    /// Synchronizes the file at `length` bytes, refuses it when it does not have the digest its
    /// source declared, and gives back the room it does not need.
    async fn complete(
        mut self,
        executor: &Executor,
        length: u64,
        expected: Option<[u8; 32]>,
    ) -> Result<Complete, Report<SnapshotStagingError>> {
        let open = self.take_open()?;
        let chunk_bytes = executor.limits().bulk_chunk_bytes.as_u64();
        let charge = match &open.digest {
            Digesting::AsWritten(_) => executor.charge_nothing(MemoryClass::Bulk),
            Digesting::WhenComplete => executor
                .reserve(MemoryClass::Bulk, chunk_bytes)
                .await
                .change_context(SnapshotStagingError::Admission)?,
        };
        let files = self.files.clone();
        executor
            .run_blocking(charge, move |_charge, cancellation| {
                cancellation
                    .check()
                    .change_context(SnapshotStagingError::Cancelled)?;
                let digest = open.digest_of(&files, length, chunk_bytes, cancellation)?;
                if let Some(expected) = expected
                    && digest != expected
                {
                    return Err(Report::new(SnapshotStagingError::DigestMismatch));
                }
                files
                    .attempt(NodeFile::StagedArtifact, Op::Sync, || {
                        open.staged.file.as_file().sync_all()
                    })
                    .map_err(Report::new)
                    .change_context(SnapshotStagingError::Write)?;
                open.staged.room.shrink_to(file_blocks(length));
                Ok(Complete {
                    staged: open.staged,
                    digest,
                })
            })
            .await
            .change_context(SnapshotStagingError::Execution)?
    }
}

impl OpenFile {
    /// Writes `bytes` at `position` in the caller's storage job.
    /// Non-security BLAKE3: checksums staged bytes as they are written in order.
    fn write_at(
        &mut self,
        files: &NodeFiles,
        position: u64,
        bytes: &[u8],
        cancellation: &Cancellation,
    ) -> Result<(), Report<SnapshotStagingError>> {
        cancellation
            .check()
            .change_context(SnapshotStagingError::Cancelled)?;
        files
            .attempt(NodeFile::StagedArtifact, Op::Write, || {
                self.staged.file.as_file().write_all_at(bytes, position)
            })
            .map_err(Report::new)
            .change_context(SnapshotStagingError::Write)?;
        if let Digesting::AsWritten(hasher) = &mut self.digest {
            hasher.update(bytes);
        }
        Ok(())
    }

    /// The digest of the `length` bytes the complete file holds, read back one chunk of at most
    /// `chunk_bytes` at a time, which the caller's job is charged for, unless every byte was hashed
    /// as it was written.
    /// Non-security BLAKE3: checksums bytes this node wrote into its own staging file.
    fn digest_of(
        &self,
        files: &NodeFiles,
        length: u64,
        chunk_bytes: u64,
        cancellation: &Cancellation,
    ) -> Result<[u8; 32], Report<SnapshotStagingError>> {
        if let Digesting::AsWritten(hasher) = &self.digest {
            return Ok(*hasher.finalize().as_bytes());
        }
        let file = self.staged.file.as_file();
        // A part that could not be written whole may lie behind the last byte the file holds.
        files
            .attempt(NodeFile::StagedArtifact, Op::Write, || file.set_len(length))
            .map_err(Report::new)
            .change_context(SnapshotStagingError::Write)?;
        let mut hasher = Hasher::new();
        let mut block = vec![
            0_u8;
            usize::try_from(length.min(chunk_bytes)).verified(
                "the block is capped at one bulk chunk, which fits every supported pointer width",
            )
        ];
        let mut position = 0_u64;
        while position < length {
            cancellation
                .check()
                .change_context(SnapshotStagingError::Cancelled)?;
            let remaining = length
                .checked_sub(position)
                .verified("the loop runs only while bytes remain");
            let wanted = usize::try_from(remaining.min(block.len().arch_into()))
                .verified("the wanted count is capped at the block length, which is a usize");
            files
                .attempt(NodeFile::StagedArtifact, Op::Read, || {
                    file.read_exact_at(&mut block[..wanted], position)
                })
                .map_err(Report::new)
                .change_context(SnapshotStagingError::Read)?;
            hasher.update(&block[..wanted]);
            let wanted: u64 = wanted.arch_into();
            position = position
                .checked_add(wanted)
                .verified("a read never passes the end of the file");
        }
        Ok(*hasher.finalize().as_bytes())
    }
}

/// Keeps no byte. An operation that assembles its output into it learns how many bytes that output
/// takes, and so how much room to ask for, without having any.
pub(crate) struct CountedOutput {
    executor: Executor,
}

impl CountedOutput {
    pub(super) fn new(executor: Executor) -> Self {
        Self { executor }
    }
}

/// Runs `encode` in one job `executor` admits under `charge`, for an output that keeps none of the
/// at most `maximum` bytes it writes.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "the caller supplies a cancellable encoder and a retained \
                               reservation to the admitted job")
)]
pub(super) async fn encode_nowhere<T: Send + 'static>(
    executor: &Executor,
    maximum: u64,
    charge: Reservation,
    encode: impl FnOnce(&mut dyn Write, &Cancellation) -> Result<T, Report<SnapshotStagingError>>
    + Send
    + 'static,
) -> Result<Encoded<T>, Report<SnapshotStagingError>> {
    let unit = usize::try_from(StagedSnapshotWriter::encoding_buffer_bytes(executor))
        .assured("the validated bulk chunk fits the node address width");
    executor
        .run_blocking(charge, move |_charge, cancellation| {
            EncodingWriter::new(&mut io::sink(), unit, None, maximum, cancellation).run(encode)
        })
        .await
        .change_context(SnapshotStagingError::Execution)?
}

impl StagedDestination for CountedOutput {
    /// How many bytes the output takes.
    type Finished = u64;

    /// A count has no bound of its own: whoever asks for the counted room learns whether the area
    /// could ever hold it.
    fn admit_end(&self, _end: u64) -> Result<(), Report<SnapshotStagingError>> {
        Ok(())
    }

    async fn write_at(
        &mut self,
        _position: u64,
        _bytes: impl AdmittedBytes,
    ) -> Result<(), Report<SnapshotStagingError>> {
        Ok(())
    }

    fn left_order(&mut self) {}

    async fn finish(
        self,
        _executor: &Executor,
        length: u64,
    ) -> Result<u64, Report<SnapshotStagingError>> {
        Ok(length)
    }
}

impl EncodingDestination for CountedOutput {
    fn executor(&self) -> &Executor {
        &self.executor
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a cancellable encoder and a retained \
                                   reservation to the admitted job")
    )]
    async fn encode_at<T: Send + 'static>(
        &mut self,
        _position: u64,
        maximum: u64,
        charge: Reservation,
        encode: impl FnOnce(&mut dyn Write, &Cancellation) -> Result<T, Report<SnapshotStagingError>>
        + Send
        + 'static,
    ) -> Result<Encoded<T>, Report<SnapshotStagingError>> {
        encode_nowhere(&self.executor, maximum, charge, encode).await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;
    use crate::runtime::snapshot_staging::test_area::{HELD_BACK, PROGRESS, TestArea, charged};

    /// A header written last, chunks larger than one read, and nothing for an empty chunk: the file
    /// holds them in their order, with the length and digest of exactly those bytes, in one file.
    #[nervix_primitives::test]
    async fn a_slot_is_filled_once_what_follows_it_was_written() {
        let area = TestArea::with_mebibytes(8);
        let large = vec![9_u8; 150 * 1024];
        let mut writer = area
            .staging
            .stage(4 * 1024 * 1024)
            .await
            .assured("an empty area has room");
        let header = writer.leave_slot(6).assured("the slot fits the room");
        for part in [
            b"body".to_vec(),
            Vec::new(),
            large.clone(),
            b"tail".to_vec(),
        ] {
            writer
                .write_chunk(charged(&area.executor, part).await)
                .await
                .assured("the part is written");
        }
        assert_eq!(area.files(), 1, "one file holds every part");
        writer
            .fill_slot(header, charged(&area.executor, b"header".to_vec()).await)
            .await
            .assured("the header fills its slot");
        let mut expected = b"headerbody".to_vec();
        expected.extend_from_slice(&large);
        expected.extend_from_slice(b"tail");
        let expected_length: u64 = expected.len().arch_into();
        assert_eq!(writer.written(), expected_length);

        let artifact = writer
            .finish_written(&area.executor)
            .await
            .assured("the file completes");
        assert_eq!(artifact.length(), expected_length);
        assert_eq!(artifact.digest(), *blake3::hash(&expected).as_bytes());
        assert_eq!(
            std::fs::read(artifact.path()).assured("the artifact reads"),
            expected
        );
        assert_eq!(area.executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
        let rest = area
            .staging
            .reserve_now(7 * 1024 * 1024)
            .assured("the rest of the area is a possible size");
        assert!(rest.is_some(), "the file gave back what it did not need");
        drop((artifact, rest));
        assert_eq!(area.files(), 0);
    }

    /// The same assembly takes exactly as many bytes when it is only counted, although the count
    /// holds no room and leaves no file.
    #[nervix_primitives::test]
    async fn a_count_takes_as_many_bytes_as_the_file_it_stands_for() {
        async fn assemble<D: EncodingDestination>(
            executor: &Executor,
            mut output: StagedSnapshotWriter<D>,
        ) -> D::Finished {
            let slot = output.leave_slot(6).assured("the slot fits");
            output
                .write_chunk(charged(executor, vec![3_u8; 70 * 1024]).await)
                .await
                .assured("the first part is written");
            let charge = executor
                .reserve(
                    MemoryClass::Bulk,
                    StagedSnapshotWriter::encoding_buffer_bytes(executor),
                )
                .await
                .assured("an untouched class grants the encoding buffer");
            let encoded = output
                .encode(200 * 1024, charge, |part, _| {
                    part.write_all(&vec![5_u8; 130 * 1024])
                        .change_context(SnapshotStagingError::Encode)?;
                    Ok("encoded")
                })
                .await
                .assured("the encoded part is written");
            assert_eq!(encoded, "encoded");
            output
                .fill_slot(slot, charged(executor, b"header".to_vec()).await)
                .await
                .assured("the slot is filled");
            output
                .finish_written(executor)
                .await
                .assured("the output completes")
        }

        let area = TestArea::with_mebibytes(1);
        let counted = assemble(&area.executor, area.staging.count()).await;
        assert_eq!(area.files(), 0, "a count leaves no file");
        let file = area
            .staging
            .stage(counted)
            .await
            .assured("the counted room is there");
        let artifact = assemble(&area.executor, file).await;

        let mut expected = b"header".to_vec();
        expected.extend_from_slice(&vec![3_u8; 70 * 1024]);
        expected.extend_from_slice(&vec![5_u8; 130 * 1024]);
        assert_eq!(artifact.length(), counted);
        assert_eq!(
            std::fs::read(artifact.path()).assured("the artifact reads"),
            expected
        );
        assert_eq!(artifact.digest(), *blake3::hash(&expected).as_bytes());
    }

    /// An encoder that writes past the part it was given is refused, and what it wrote is not part
    /// of the file, whose digest covers only what followed.
    #[nervix_primitives::test]
    async fn an_encoded_part_stays_within_its_bound() {
        let area = TestArea::with_mebibytes(1);
        let mut writer = area
            .staging
            .stage(64)
            .await
            .assured("an empty area has room");
        let refused = writer
            .encode(
                6,
                area.executor.charge_nothing(MemoryClass::Bulk),
                |part, _| {
                    part.write_all(b"three")
                        .change_context(SnapshotStagingError::Encode)?;
                    part.write_all(b"four")
                        .change_context(SnapshotStagingError::Encode)
                },
            )
            .await
            .expect_err("the part passes its bound");
        assert!(matches!(
            refused.current_context(),
            SnapshotStagingError::Encode
        ));
        assert_eq!(writer.written(), 0);

        writer
            .write_chunk(charged(&area.executor, b"kept".to_vec()).await)
            .await
            .assured("the file goes on behind the last part it holds");
        let artifact = writer
            .finish_written(&area.executor)
            .await
            .assured("the file completes");
        assert_eq!(
            std::fs::read(artifact.path()).assured("the artifact reads"),
            b"kept"
        );
        assert_eq!(artifact.digest(), *blake3::hash(b"kept").as_bytes());
    }

    /// The bytes a file may hold are the room it was given, slots included, and a slot takes
    /// exactly what it was left for.
    #[nervix_primitives::test]
    async fn a_file_never_holds_more_than_its_room() {
        let area = TestArea::with_mebibytes(1);
        let mut writer = area
            .staging
            .stage(8)
            .await
            .assured("an empty area has room");
        let slot = writer.leave_slot(5).assured("the slot fits the room");
        for refused in [
            writer.leave_slot(4).expect_err("the slot passes the room"),
            writer
                .write_chunk(charged(&area.executor, b"four".to_vec()).await)
                .await
                .expect_err("the chunk passes the room"),
        ] {
            assert!(matches!(
                refused.current_context(),
                SnapshotStagingError::LengthMismatch {
                    actual: 9,
                    declared: 8
                }
            ));
        }
        let refused = writer
            .fill_slot(slot, charged(&area.executor, b"four".to_vec()).await)
            .await
            .expect_err("a slot is filled whole");
        assert!(matches!(
            refused.current_context(),
            SnapshotStagingError::LengthMismatch {
                actual: 4,
                declared: 5
            }
        ));
        let refused = writer
            .finish_artifact()
            .await
            .expect_err("an artifact is as long as it declared");
        assert!(matches!(
            refused.current_context(),
            SnapshotStagingError::LengthMismatch {
                actual: 5,
                declared: 8
            }
        ));
    }

    /// Reading a file back for its digest draws on the share its operation holds. A class full but
    /// for that share never makes it wait beside the share, where the operation's own bytes could
    /// be what it waits for.
    #[nervix_primitives::test]
    async fn a_file_is_read_back_within_the_share_its_operation_holds() {
        let area = TestArea::with_mebibytes(1);
        let executor = &area.executor;
        let mut writer = area
            .staging
            .stage(200 * 1024)
            .await
            .assured("an empty area has room");
        let slot = writer.leave_slot(1).assured("the slot fits the room");
        writer
            .write_chunk(charged(executor, vec![5_u8; 150 * 1024]).await)
            .await
            .assured("the body is written");
        writer
            .fill_slot(slot, charged(executor, vec![5_u8]).await)
            .await
            .assured("the header is written");
        let share = executor
            .reserve_allowance(
                MemoryClass::Bulk,
                executor.limits().bulk_chunk_bytes.as_u64(),
            )
            .await
            .assured("an untouched class grants one chunk");
        let held = executor
            .try_reserve(
                MemoryClass::Bulk,
                executor.memory(MemoryClass::Bulk).available_bytes(),
            )
            .assured("the test holds the class but the operation's share");

        let artifact = nervix_primitives::time::timeout(PROGRESS, writer.finish_written(&share))
            .await
            .expect("the file is read back within the share instead of waiting beside it")
            .assured("the file completes");

        assert_eq!(
            std::fs::read(artifact.path()).assured("the artifact reads"),
            vec![5_u8; 150 * 1024 + 1]
        );
        drop((share, held));
        assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
    }

    /// A full area holds a file back until room frees, and the wait keeps nothing. A file larger
    /// than the area is refused at once, because no wait could end.
    #[nervix_primitives::test]
    async fn a_full_area_holds_the_next_file_back() {
        let area = TestArea::with_mebibytes(2);
        let first = area
            .staging
            .stage(2 * 1024 * 1024)
            .await
            .assured("an empty area has room");
        assert!(
            area.staging
                .reserve_now(1)
                .assured("one byte is a possible size")
                .is_none()
        );
        {
            let mut second = std::pin::pin!(area.staging.stage(1));
            assert!(
                nervix_primitives::time::timeout(HELD_BACK, second.as_mut())
                    .await
                    .is_err(),
                "the full area holds the second file back"
            );
            assert_eq!(area.files(), 1);
            drop(first);
            nervix_primitives::time::timeout(PROGRESS, second)
                .await
                .assured("the wait ends once the first file is gone")
                .assured("the second file opens");
        }
        let Err(refused) = area.staging.stage(2 * 1024 * 1024 + 1).await else {
            panic!("a file larger than the whole area is refused");
        };
        assert!(matches!(
            refused.current_context(),
            SnapshotStagingError::QuotaExceeded {
                actual,
                limit
            } if *actual == 2 * 1024 * 1024 + 1 && *limit == 2 * 1024 * 1024
        ));
        assert_eq!(area.files(), 0);
    }
}
