//! An archived checkpoint converted into its native form, as often as its room makes necessary.
//!
//! A conversion writes the same bytes each time it runs. Planning runs each one once and only
//! counts what it writes. An installation keeps a checkpoint in one file where there is room for
//! the whole of it, and otherwise runs its conversion again for every piece that fits. So a restore
//! never waits for staging room once it holds its archive, and is never refused for want of it.
//!
//! Layer: control plane.
//! - **Owns.** Where each run of a conversion writes, how often it runs, and the pieces an
//!   installation takes from it.
//! - **Depends on.** The staging area's outputs, the room its restore claimed beside the archive,
//!   and the charge of the archive's description.
//! - **Must not know.** What a conversion decodes or encodes, or which nodes its checkpoint goes to.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns how often a restore converts what its archive holds"
    )
)]

use std::{future::Future, num::NonZeroU64};

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_execution::Executor;
use nervix_primitives::sync::Arc;
use thiserror::Error;

use super::prepare::DescriptionCharge;
use crate::runtime::{
    CountedOutput, EncodingDestination, InOrder, LateParts, LatePartsOutput, MeasuredOutput,
    Measuring, PieceOutput, SnapshotStaging, SnapshotStagingError, StagedArtifact,
    StagedDestination, StagedSnapshotWriter, StagingClaim,
};

/// About how many bytes a checkpoint will take, which the room of its file is asked for by.
///
/// Room beyond the checkpoint is given back once the file is complete, and too little of it costs
/// another run, never a byte.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ExpectedLength(u64);

impl ExpectedLength {
    pub(super) fn of(bytes: u64) -> Self {
        Self(bytes)
    }

    /// Expects `copies` times `bytes` more.
    pub(super) fn add(&mut self, copies: u64, bytes: u64) {
        let more = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a length beyond u64 bytes asks for all the room there is",
            bytes.saturating_mul(copies)
        );
        self.0 = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a length beyond u64 bytes asks for all the room there is",
            self.0.saturating_add(more)
        );
    }

    /// An even share of this length, which `parts` checkpoints divide.
    pub(super) fn divided_among(self, parts: NonZeroU64) -> Self {
        Self(self.0.div_ceil(parts.get()))
    }
}

/// Where one run of a conversion writes its checkpoint.
pub(super) trait CheckpointOutputs: Sync {
    /// What the run writes into.
    type Destination: EncodingDestination;

    /// An empty output for one attempt at the run, which expects to write `expected` bytes. An
    /// attempt that starts over has let go of the output before.
    fn open(
        &self,
        expected: ExpectedLength,
    ) -> impl Future<
        Output = Result<StagedSnapshotWriter<Self::Destination>, Report<SnapshotStagingError>>,
    > + Send;
}

/// What a run of a conversion leaves in `O`.
pub(super) type Converted<O> =
    <<O as CheckpointOutputs>::Destination as StagedDestination>::Finished;

/// An archived checkpoint that converts into the same native bytes each time it is asked to.
pub(super) trait CheckpointConversion: Sync {
    /// Why the archive could not be converted.
    type Error: error_stack::Context;

    /// The most bytes of the checkpoint that are written after what follows them, such as a header
    /// that counts it, and zero for a checkpoint written in order.
    fn late_bytes(&self) -> u64;

    /// Converts the whole checkpoint into one of `outputs`. None when the archive holds nothing the
    /// checkpoint would keep.
    fn convert<O: CheckpointOutputs>(
        &self,
        outputs: &O,
    ) -> impl Future<Output = Result<Option<Converted<O>>, Report<Self::Error>>> + Send;
}

/// Counts what a run writes and keeps none of it.
struct CountedOutputs<'r> {
    staging: &'r SnapshotStaging,
}

impl CheckpointOutputs for CountedOutputs<'_> {
    type Destination = CountedOutput;

    async fn open(
        &self,
        _expected: ExpectedLength,
    ) -> Result<StagedSnapshotWriter<CountedOutput>, Report<SnapshotStagingError>> {
        Ok(self.staging.count())
    }
}

/// Keeps only what a run writes after what follows it.
struct LatePartOutputs<'r> {
    executor: &'r Executor,
    description: &'r DescriptionCharge,
    /// The most bytes the parts take.
    bytes: u64,
}

impl CheckpointOutputs for LatePartOutputs<'_> {
    type Destination = LatePartsOutput;

    async fn open(
        &self,
        _expected: ExpectedLength,
    ) -> Result<StagedSnapshotWriter<LatePartsOutput>, Report<SnapshotStagingError>> {
        let room = self
            .description
            .late_parts(self.bytes)
            .await
            .change_context(SnapshotStagingError::Admission)?;
        Ok(StagedSnapshotWriter::late_parts(self.executor, room))
    }
}

/// Measures a run, whose late parts an earlier one kept.
struct MeasuredOutputs<'r> {
    executor: &'r Executor,
    late: Arc<LateParts>,
}

impl CheckpointOutputs for MeasuredOutputs<'_> {
    type Destination = InOrder<Measuring>;

    async fn open(
        &self,
        _expected: ExpectedLength,
    ) -> Result<StagedSnapshotWriter<InOrder<Measuring>>, Report<SnapshotStagingError>> {
        Ok(StagedSnapshotWriter::in_order(
            Measuring::new(self.executor),
            Arc::clone(&self.late),
        ))
    }
}

/// Keeps as much of a run as there is room for now, from one place of the checkpoint on.
struct PieceOutputs<'r> {
    claim: &'r StagingClaim,
    position: u64,
    /// What the checkpoint has left from `position` on, once it was measured.
    remaining: Option<u64>,
}

impl CheckpointOutputs for PieceOutputs<'_> {
    type Destination = PieceOutput;

    async fn open(
        &self,
        expected: ExpectedLength,
    ) -> Result<StagedSnapshotWriter<PieceOutput>, Report<SnapshotStagingError>> {
        let ExpectedLength(expected) = expected;
        let bytes = self.remaining.unwrap_or(expected);
        self.claim
            .hold_most_now(bytes)?
            .open_piece(self.position)
            .await
    }
}

/// Runs `conversion` once and keeps nothing of it, so what would refuse its installation refuses the
/// restore before anything changes.
pub(super) async fn check<C: CheckpointConversion>(
    staging: &SnapshotStaging,
    conversion: &C,
) -> Result<(), Report<C::Error>> {
    conversion.convert(&CountedOutputs { staging }).await?;
    Ok(())
}

/// Why an archived checkpoint could not be brought into the pieces its installation takes.
#[derive(Debug, Error)]
pub(super) enum CheckpointConversionError {
    #[error("an archived checkpoint could not be converted")]
    Conversion,
    /// The nodes that take the pieces compare the whole checkpoint with its digest, so a conversion
    /// that broke its contract unnoticed is refused there.
    #[error("an archived checkpoint converted into other bytes when it was converted again")]
    Unrepeatable,
}

/// What one run of `conversion`, which gave a checkpoint before, leaves in one of `outputs`.
async fn convert_again<C: CheckpointConversion, O: CheckpointOutputs>(
    conversion: &C,
    outputs: &O,
) -> Result<Converted<O>, Report<CheckpointConversionError>> {
    let converted = conversion
        .convert(outputs)
        .await
        .change_context(CheckpointConversionError::Conversion)?;
    converted.ok_or_else(|| Report::new(CheckpointConversionError::Unrepeatable))
}

/// What the checkpoints of one installation are converted within, one of them at a time.
pub(super) struct InstallationRoom<'r> {
    /// Admits the encoders of a run that keeps no file.
    executor: &'r Executor,
    /// What the restore claimed. Beside its archive, only a piece of a checkpoint takes any of it.
    claim: &'r StagingClaim,
    description: &'r DescriptionCharge,
}

impl<'r> InstallationRoom<'r> {
    pub(super) fn new(
        executor: &'r Executor,
        claim: &'r StagingClaim,
        description: &'r DescriptionCharge,
    ) -> Self {
        Self {
            executor,
            claim,
            description,
        }
    }

    /// The checkpoint of `conversion`, measured, with its first piece at hand. None when the archive
    /// holds nothing the checkpoint would keep.
    ///
    /// With room for a whole file the conversion runs once. Without it, it runs again to be measured,
    /// and once more before that when it writes a part late, and then once for each further piece.
    pub(super) async fn convert<'c, C: CheckpointConversion>(
        &self,
        conversion: &'c C,
    ) -> Result<Option<CheckpointPieces<'c, C>>, Report<CheckpointConversionError>>
    where
        'r: 'c,
    {
        let first = conversion
            .convert(&PieceOutputs {
                claim: self.claim,
                position: 0,
                remaining: None,
            })
            .await
            .change_context(CheckpointConversionError::Conversion)?;
        let Some(first) = first else {
            return Ok(None);
        };
        let length = first.output_length();
        let whole = first.is_whole();
        let first = first.into_file();
        let digest = if whole {
            first.digest()
        } else {
            let measured = self.measure(conversion).await?;
            if measured.length != length {
                return Err(Report::new(CheckpointConversionError::Unrepeatable));
            }
            measured.digest
        };
        Ok(Some(CheckpointPieces {
            conversion,
            claim: self.claim,
            length,
            digest,
            first: Some(first),
            handed_out: 0,
        }))
    }

    /// The length and digest of the checkpoint `conversion` gives, which no file holds whole.
    async fn measure<C: CheckpointConversion>(
        &self,
        conversion: &C,
    ) -> Result<MeasuredOutput, Report<CheckpointConversionError>> {
        let mut late = LateParts::default();
        let late_bytes = conversion.late_bytes();
        if late_bytes > 0 {
            let outputs = LatePartOutputs {
                executor: self.executor,
                description: self.description,
                bytes: late_bytes,
            };
            late = convert_again(conversion, &outputs).await?;
        }
        let outputs = MeasuredOutputs {
            executor: self.executor,
            late: Arc::new(late),
        };
        convert_again(conversion, &outputs).await
    }
}

/// One converted checkpoint, taken piece by piece in order.
pub(super) struct CheckpointPieces<'c, C> {
    conversion: &'c C,
    claim: &'c StagingClaim,
    /// What the whole checkpoint takes.
    length: u64,
    /// The digest of the whole checkpoint.
    digest: [u8; 32],
    /// The piece the checkpoint starts with, until it is handed out.
    first: Option<StagedArtifact>,
    /// How much of the checkpoint the pieces handed out hold.
    handed_out: u64,
}

impl<C: CheckpointConversion> CheckpointPieces<'_, C> {
    /// What the whole checkpoint takes.
    pub(super) fn length(&self) -> u64 {
        self.length
    }

    /// The digest of the whole checkpoint.
    pub(super) fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// The next piece, and none once every byte was handed out. Every piece but the last ends where a
    /// block of the staging area does.
    ///
    /// The caller has let go of the piece before, whose room this one may need.
    pub(super) async fn next(
        &mut self,
    ) -> Result<Option<Arc<StagedArtifact>>, Report<CheckpointConversionError>> {
        let piece = match self.first.take() {
            Some(first) => first,
            None => {
                let remaining = self
                    .length
                    .checked_sub(self.handed_out)
                    .verified("each piece was found to lie within the checkpoint");
                if remaining == 0 {
                    return Ok(None);
                }
                let outputs = PieceOutputs {
                    claim: self.claim,
                    position: self.handed_out,
                    remaining: Some(remaining),
                };
                let piece = convert_again(self.conversion, &outputs).await?;
                if piece.output_length() != self.length {
                    return Err(Report::new(CheckpointConversionError::Unrepeatable));
                }
                piece.into_file()
            }
        };
        self.handed_out = self
            .handed_out
            .checked_add(piece.length())
            .assured("a piece ends no later than the output it is a part of");
        Ok(Some(Arc::new(piece)))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use arch_into::ArchInto as _;
    use meticulous::ResultExt as _;
    use nervix_execution::MemoryClass;
    use nervix_primitives::sync::atomic::{AtomicU32, Ordering};

    use super::*;
    use crate::runtime::{Runtime, StagingNeed};

    const MIB: u64 = 1024 * 1024;
    const HEADER_BYTES: u64 = 8;

    #[derive(Debug, Error)]
    #[error("the scripted checkpoint could not be converted")]
    struct ScriptError;

    /// How a scripted checkpoint counts what it holds.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Count {
        /// In a header, written after what it counts.
        Ahead,
        /// Behind what it counts.
        Behind,
    }

    /// A checkpoint of numbered chunks and one encoded part.
    struct Script {
        executor: Executor,
        count: Count,
        chunks: u64,
        expected: u64,
        /// The run from which on the checkpoint holds one chunk less, which no conversion may do.
        changes_at: Option<u32>,
        runs: AtomicU32,
    }

    impl Script {
        /// A length no block or unit ends with.
        const CHUNK_BYTES: usize = 48 * 1024 + 11;

        fn new(executor: &Executor, count: Count, chunks: u64) -> Self {
            Self {
                executor: executor.clone(),
                count,
                chunks,
                expected: 0,
                changes_at: None,
                runs: AtomicU32::new(0),
            }
        }

        /// How often the checkpoint was converted.
        fn runs(&self) -> u32 {
            self.runs.load(Ordering::Relaxed)
        }

        async fn write<O: CheckpointOutputs>(
            &self,
            outputs: &O,
        ) -> Result<Converted<O>, Report<SnapshotStagingError>> {
            let run = self.runs.fetch_add(1, Ordering::Relaxed);
            let mut chunks = self.chunks;
            if self.changes_at.is_some_and(|changes_at| run >= changes_at) {
                chunks -= 1;
            }
            let count = self
                .executor
                .charge_owned(MemoryClass::Bulk, chunks.to_le_bytes().to_vec())
                .await
                .assured("a count is admitted");
            let mut output = outputs.open(ExpectedLength::of(self.expected)).await?;
            let header = match self.count {
                Count::Ahead => Some(output.leave_slot(HEADER_BYTES)?),
                Count::Behind => None,
            };
            for chunk in 0..chunks {
                let value = u8::try_from(chunk % 251).assured("a remainder by 251 fits a byte");
                let chunk = self
                    .executor
                    .charge_owned(MemoryClass::Bulk, vec![value; Self::CHUNK_BYTES])
                    .await
                    .assured("one chunk is admitted");
                output.write_chunk(chunk).await?;
            }
            let buffer = StagedSnapshotWriter::encoding_buffer_bytes(&self.executor);
            let charge = self
                .executor
                .reserve(MemoryClass::Bulk, buffer)
                .await
                .assured("one buffer is admitted");
            output
                .encode(u64::MAX, charge, |output, _cancellation| {
                    output
                        .write_all(&[7; 12_345])
                        .assured("the output takes what it is given");
                    Ok(())
                })
                .await?;
            match header {
                Some(header) => output.fill_slot(header, count).await?,
                None => output.write_chunk(count).await?,
            }
            output.finish_written(&self.executor).await
        }
    }

    impl CheckpointConversion for Script {
        type Error = ScriptError;

        fn late_bytes(&self) -> u64 {
            match self.count {
                Count::Ahead => HEADER_BYTES,
                Count::Behind => 0,
            }
        }

        async fn convert<O: CheckpointOutputs>(
            &self,
            outputs: &O,
        ) -> Result<Option<Converted<O>>, Report<ScriptError>> {
            if self.chunks == 0 {
                return Ok(None);
            }
            self.write(outputs)
                .await
                .change_context(ScriptError)
                .map(Some)
        }
    }

    /// A node whose staging area has six blocks, one of them claimed by a restore for its
    /// conversions.
    struct RestoringNode {
        runtime: Runtime,
        claim: StagingClaim,
        description: DescriptionCharge,
    }

    impl RestoringNode {
        async fn new() -> Self {
            let runtime = Runtime::with_staging_area(6, None);
            let claim = runtime
                .snapshot_staging()
                .claim(StagingNeed::of_file(MIB))
                .await
                .assured("an empty area promises a block");
            claim.call_in().await;
            let charge = runtime
                .executor()
                .reserve(MemoryClass::RestoreMetadata, MIB)
                .await
                .assured("the archive's description is admitted");
            let description = DescriptionCharge::new(runtime.executor(), charge);
            Self {
                runtime,
                claim,
                description,
            }
        }

        fn room(&self) -> InstallationRoom<'_> {
            InstallationRoom::new(self.runtime.executor(), &self.claim, &self.description)
        }

        /// Fills whatever nobody claimed of the area.
        async fn fill(&self) -> StagedSnapshotWriter {
            self.runtime
                .snapshot_staging()
                .stage(5 * MIB)
                .await
                .assured("the rest of the area is free")
        }
    }

    /// Takes every piece of `pieces`, whose sizes are `sizes`, and checks that they are the
    /// checkpoint they were measured as.
    async fn take_all<C: CheckpointConversion>(
        mut pieces: CheckpointPieces<'_, C>,
        mut sizes: impl FnMut(u64),
    ) -> Vec<u8> {
        let mut checkpoint = Vec::new();
        while let Some(piece) = pieces.next().await.assured("the next piece converts") {
            sizes(piece.length());
            checkpoint.extend(std::fs::read(piece.path()).assured("a finished file reads"));
        }
        let length: u64 = checkpoint.len().arch_into();
        assert_eq!(length, pieces.length());
        assert_eq!(*blake3::hash(&checkpoint).as_bytes(), pieces.digest());
        checkpoint
    }

    /// With room for a whole file a conversion runs once, however little of it was expected to be
    /// needed. In a full area it takes the one block its restore claimed, piece by piece, and gives
    /// the same checkpoint.
    #[nervix_primitives::test]
    async fn a_checkpoint_comes_whole_or_in_pieces_of_its_restores_own_room() {
        let node = RestoringNode::new().await;
        let room = node.room();
        for count in [Count::Ahead, Count::Behind] {
            let mut script = Script::new(node.runtime.executor(), count, 70);
            script.expected = 4 * MIB;
            let whole = room
                .convert(&script)
                .await
                .assured("the checkpoint converts")
                .assured("the archive holds a checkpoint");
            let mut sizes = Vec::new();
            let whole = take_all(whole, |size| sizes.push(size)).await;
            assert_eq!(sizes.len(), 1, "one file holds the checkpoint");
            assert_eq!(script.runs(), 1);

            let full = node.fill().await;
            let script = Script::new(node.runtime.executor(), count, 70);
            let pieces = room
                .convert(&script)
                .await
                .assured("a full area does not refuse the checkpoint")
                .assured("the archive holds a checkpoint");
            let mut sizes = Vec::new();
            let together = take_all(pieces, |size| sizes.push(size)).await;
            assert!(
                together == whole,
                "the pieces are the bytes of the whole file"
            );
            let last = sizes.pop().assured("there is a last piece");
            assert_eq!(sizes, [MIB, MIB, MIB]);
            assert!(last < MIB);
            let measuring = match count {
                Count::Ahead => 2,
                Count::Behind => 1,
            };
            assert_eq!(script.runs(), 4 + measuring);
            drop(full);
        }
        let executor = node.runtime.executor();
        assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
        assert_eq!(
            executor.memory(MemoryClass::RestoreMetadata).reserved_bytes,
            MIB,
            "the late parts lay within the charge of the archive's description"
        );
    }

    /// Nothing is left behind by an archive that holds nothing for the checkpoint, nor by a check.
    #[nervix_primitives::test]
    async fn a_check_and_an_empty_checkpoint_take_no_room() {
        let node = RestoringNode::new().await;
        let staging = node.runtime.snapshot_staging();
        let _full = node.fill().await;
        let script = Script::new(node.runtime.executor(), Count::Ahead, 70);
        let kept = node
            .claim
            .hold_now(MIB)
            .assured("the claim covers a block")
            .assured("nothing borrows the claim's room");
        check(staging, &script)
            .await
            .assured("a check needs no room at all");
        assert_eq!(script.runs(), 1);
        drop(kept);

        let empty = Script::new(node.runtime.executor(), Count::Ahead, 0);
        let pieces = node
            .room()
            .convert(&empty)
            .await
            .assured("an archive without rows converts");
        assert!(pieces.is_none());
    }

    /// A conversion that gives another checkpoint when it runs again is refused, whether that shows
    /// while it is measured or in a later piece.
    #[nervix_primitives::test]
    async fn a_checkpoint_that_changes_between_its_runs_is_refused() {
        let node = RestoringNode::new().await;
        let _full = node.fill().await;
        for changes_at in [1, 2] {
            let mut script = Script::new(node.runtime.executor(), Count::Ahead, 70);
            script.changes_at = Some(changes_at);
            let Err(refused) = node.room().convert(&script).await else {
                panic!("a checkpoint measured as another one is refused");
            };
            // A header that counts other rows is found by the measurement itself, and another length
            // by whoever compares it with the first run's.
            let by_the_measurement = matches!(
                refused.downcast_ref::<SnapshotStagingError>(),
                Some(SnapshotStagingError::Unrepeatable)
            );
            let by_the_length = matches!(
                refused.current_context(),
                CheckpointConversionError::Unrepeatable
            );
            assert!(by_the_measurement || by_the_length, "{refused:#}");
        }
        let mut script = Script::new(node.runtime.executor(), Count::Ahead, 70);
        script.changes_at = Some(3);
        let mut pieces = node
            .room()
            .convert(&script)
            .await
            .assured("the checkpoint is measured")
            .assured("the archive holds a checkpoint");
        let first = pieces.next().await.assured("the first piece is at hand");
        drop(first);
        let refused = pieces
            .next()
            .await
            .expect_err("a piece of another checkpoint is refused");
        assert!(matches!(
            refused.current_context(),
            CheckpointConversionError::Unrepeatable
        ));
    }
}
