//! What an assembly writes, brought into strict order for an output that takes bytes only that way,
//! such as a digest or the chunks of a stored checkpoint.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The parts an assembly writes only after what follows them, as one run of it left
//!   them, their place in the next run, and the length and digest of an output kept nowhere.
//! - **Depends on.** The staged writer's destination contract, and the memory its caller set aside
//!   for the parts kept between two runs.
//! - **Must not know.** What the assembly holds, or where its bytes go.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    collections::BTreeMap,
    future::Future,
    io::{self, Write},
};

use arch_into::ArchInto as _;
/// Non-security BLAKE3: names the content of a checkpoint this node assembles; its owner scopes it.
use blake3::Hasher;
use error_stack::{Report, ResultExt as _};
use nervix_execution::{
    COOPERATIVE_UNIT_BYTES, Cancellation, ChargedBytes, Executor, Reservation, yield_unit,
};
use nervix_primitives::sync::Arc;

use super::{
    SnapshotStagingError,
    encoding::{Encoded, EncodingWriter},
    writer::{
        AdmittedBytes, EncodingDestination, StagedDestination, StagedSnapshotWriter, encode_nowhere,
    },
};

/// A checkpoint laid out before any of it is encoded.
///
/// It can be written any number of times, and is the same bytes each time: its owner changes
/// nothing it was laid out from.
pub(crate) trait LaidOutCheckpoint: Sync {
    /// Why the checkpoint could not be encoded.
    type Error: error_stack::Context;

    /// The most bytes the checkpoint takes, which is the room its file needs.
    fn bound(&self) -> u64;

    /// The most bytes of the parts it writes only after what follows them, such as a header that
    /// counts it, and zero for a checkpoint written in order. A part that nothing follows is written
    /// in order after all, so an empty checkpoint may write less than this late.
    fn late_bytes(&self) -> u64;

    /// The most state-read memory one write of it holds for what its parts are encoded from, beside
    /// the memory its owner keeps anyway.
    fn working_bytes(&self) -> u64;

    /// Writes the checkpoint behind what `output` holds so far. Each encoded part is charged to the
    /// bulk class until `output` took it, and everything else through `executor`.
    fn write_into<D: StagedDestination>(
        &self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> impl Future<Output = Result<(), Report<Self::Error>>> + Send;
}

/// An output that takes its bytes only in order.
pub(crate) trait OrderedOutput: Send + 'static {
    /// What the complete output is.
    type Finished: Send + 'static;

    /// Takes the next bytes. The step waits for no memory of the bulk class, which its caller holds
    /// a part of.
    fn take(
        &mut self,
        bytes: &[u8],
    ) -> impl Future<Output = Result<(), Report<SnapshotStagingError>>> + Send;

    /// Completes the output.
    fn finish(
        self,
    ) -> impl Future<Output = Result<Self::Finished, Report<SnapshotStagingError>>> + Send;
}

/// The parts of an assembly that it writes only after what follows them, such as a header that
/// counts it, each by the place it lies at.
#[derive(Debug, Default)]
pub(crate) struct LateParts(BTreeMap<u64, ChargedBytes>);

/// Keeps nothing of an output but its late parts, in the memory its caller set aside for them.
pub(crate) struct LatePartsOutput {
    late: LateParts,
    /// What the caller set aside for the late parts and none of them took yet.
    room: Reservation,
    /// Where the bytes written so far end.
    end: u64,
    /// Admits the encoders that write into the output.
    executor: Executor,
}

/// Hands what an assembly writes to `output` in order.
///
/// Where the assembly leaves a slot, `output` takes the late part an earlier run of the same
/// assembly filled that slot with. The part this run fills it with then has to be the same bytes.
pub(crate) struct InOrder<O> {
    output: O,
    late: Arc<LateParts>,
    /// How many bytes `output` took.
    taken: u64,
}

/// The length and digest of an output that was kept nowhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MeasuredOutput {
    pub(crate) length: u64,
    pub(crate) digest: [u8; 32],
}

/// Measures the bytes it takes without keeping them.
pub(crate) struct Measuring {
    /// Non-security BLAKE3: names the content of the measured output. An encoder that failed took it
    /// along, with a part of its bytes, so nothing more is measured.
    hasher: Option<Box<Hasher>>,
    /// Admits the encoders that write into the measurement.
    executor: Executor,
}

/// What an encoder left of a measurement.
struct MeasuredPart<T> {
    hasher: Box<Hasher>,
    encoded: Encoded<T>,
}

impl StagedSnapshotWriter<LatePartsOutput> {
    /// A writer that keeps only the parts an assembly writes late, each in its share of `room`.
    ///
    /// The parts live until the assembly was written again, so `room` belongs to a memory class
    /// that its owner may hold through everything the later runs wait for. A part beyond it ends the
    /// run.
    pub(crate) fn late_parts(executor: &Executor, room: Reservation) -> Self {
        Self::writing_to(LatePartsOutput {
            late: LateParts::default(),
            room,
            end: 0,
            executor: executor.clone(),
        })
    }
}

impl<O: OrderedOutput> StagedSnapshotWriter<InOrder<O>> {
    /// A writer that hands an assembly to `output` in order. `late` holds the parts the assembly
    /// writes late, and nothing for one that writes in order by itself.
    pub(crate) fn in_order(output: O, late: Arc<LateParts>) -> Self {
        Self::writing_to(InOrder {
            output,
            late,
            taken: 0,
        })
    }
}

impl StagedDestination for LatePartsOutput {
    type Finished = LateParts;

    /// The parts are as many and as long as the slots their assembly leaves, which bound them.
    fn admit_end(&self, _end: u64) -> Result<(), Report<SnapshotStagingError>> {
        Ok(())
    }

    async fn write_at(
        &mut self,
        position: u64,
        bytes: impl AdmittedBytes,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let bytes = bytes.as_ref();
        if position < self.end {
            let charge = self
                .room
                .split_off(bytes.len().arch_into())
                .change_context(SnapshotStagingError::Admission)?;
            let kept = ChargedBytes::from_owned(bytes.to_vec(), charge);
            self.late.0.insert(position, kept);
            return Ok(());
        }
        self.end = end_of(position, bytes)?;
        Ok(())
    }

    fn left_order(&mut self) {}

    async fn finish(
        self,
        _executor: &Executor,
        _length: u64,
    ) -> Result<LateParts, Report<SnapshotStagingError>> {
        Ok(self.late)
    }
}

impl EncodingDestination for LatePartsOutput {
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
        position: u64,
        maximum: u64,
        charge: Reservation,
        encode: impl FnOnce(&mut dyn Write, &Cancellation) -> Result<T, Report<SnapshotStagingError>>
        + Send
        + 'static,
    ) -> Result<Encoded<T>, Report<SnapshotStagingError>> {
        let encoded = encode_nowhere(&self.executor, maximum, charge, encode).await?;
        self.end = end_after(position, encoded.length)?;
        Ok(encoded)
    }
}

impl<O: OrderedOutput> StagedDestination for InOrder<O> {
    type Finished = O::Finished;

    /// The output refuses what passes its own bound.
    fn admit_end(&self, _end: u64) -> Result<(), Report<SnapshotStagingError>> {
        Ok(())
    }

    async fn write_at(
        &mut self,
        position: u64,
        bytes: impl AdmittedBytes,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let bytes = bytes.as_ref();
        if position < self.taken {
            let known = self.late.0.get(&position);
            if known.is_none_or(|known| known.as_ref() != bytes) {
                return Err(Report::new(SnapshotStagingError::Unrepeatable));
            }
            return Ok(());
        }
        self.fill_slots(position).await?;
        self.take(bytes).await
    }

    fn left_order(&mut self) {}

    async fn finish(
        mut self,
        _executor: &Executor,
        length: u64,
    ) -> Result<O::Finished, Report<SnapshotStagingError>> {
        self.fill_slots(length).await?;
        self.output.finish().await
    }
}

impl EncodingDestination for InOrder<Measuring> {
    fn executor(&self) -> &Executor {
        &self.output.executor
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a cancellable encoder and a retained \
                                   reservation to the admitted job")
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
        self.fill_slots(position).await?;
        let encoded = self.output.encode(maximum, charge, encode).await?;
        self.taken = end_after(position, encoded.length)?;
        Ok(encoded)
    }
}

impl<O: OrderedOutput> InOrder<O> {
    /// Hands the output the late parts between what it took and `position`, which end exactly there
    /// in every run of the same assembly.
    async fn fill_slots(&mut self, position: u64) -> Result<(), Report<SnapshotStagingError>> {
        let late = Arc::clone(&self.late);
        while self.taken < position {
            nervix_primitives::task::consume_budget().await;
            let Some(part) = late.0.get(&self.taken) else {
                return Err(Report::new(SnapshotStagingError::Unrepeatable));
            };
            self.take(part.as_ref()).await?;
        }
        if self.taken > position {
            return Err(Report::new(SnapshotStagingError::Unrepeatable));
        }
        Ok(())
    }

    async fn take(&mut self, bytes: &[u8]) -> Result<(), Report<SnapshotStagingError>> {
        self.output.take(bytes).await?;
        self.taken = end_of(self.taken, bytes)?;
        Ok(())
    }
}

impl Measuring {
    /// A measurement that took nothing yet, whose encoders `executor` admits.
    /// Non-security BLAKE3: starts the checksum that names the measured output.
    pub(crate) fn new(executor: &Executor) -> Self {
        Self {
            hasher: Some(Box::new(Hasher::new())),
            executor: executor.clone(),
        }
    }

    /// The checksum so far, which an encoder that failed took with it.
    fn hasher(&mut self) -> Result<Box<Hasher>, Report<SnapshotStagingError>> {
        self.hasher
            .take()
            .ok_or_else(|| Report::new(SnapshotStagingError::Execution))
    }

    /// Takes the at most `maximum` bytes `encode` writes in one admitted job under `charge`.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a cancellable encoder and a retained \
                                   reservation to the admitted job")
    )]
    async fn encode<T: Send + 'static>(
        &mut self,
        maximum: u64,
        charge: Reservation,
        encode: impl FnOnce(&mut dyn Write, &Cancellation) -> Result<T, Report<SnapshotStagingError>>
        + Send
        + 'static,
    ) -> Result<Encoded<T>, Report<SnapshotStagingError>> {
        let mut hasher = self.hasher()?;
        let unit: usize = StagedSnapshotWriter::encoding_buffer_bytes(&self.executor).arch_into();
        let measured = self
            .executor
            .run_blocking(charge, move |_charge, cancellation| {
                let encoded = EncodingWriter::new(
                    &mut io::sink(),
                    unit,
                    Some(&mut *hasher),
                    maximum,
                    cancellation,
                )
                .run(encode)?;
                Ok::<_, Report<SnapshotStagingError>>(MeasuredPart { hasher, encoded })
            })
            .await
            .change_context(SnapshotStagingError::Execution)??;
        self.hasher = Some(measured.hasher);
        Ok(measured.encoded)
    }
}

impl OrderedOutput for Measuring {
    type Finished = MeasuredOutput;

    async fn take(&mut self, bytes: &[u8]) -> Result<(), Report<SnapshotStagingError>> {
        let mut hasher = self.hasher()?;
        for unit in bytes.chunks(COOPERATIVE_UNIT_BYTES.arch_into()) {
            nervix_primitives::task::consume_budget().await;
            hasher.update(unit);
            yield_unit().await;
        }
        self.hasher = Some(hasher);
        Ok(())
    }

    async fn finish(mut self) -> Result<MeasuredOutput, Report<SnapshotStagingError>> {
        let hasher = self.hasher()?;
        Ok(MeasuredOutput {
            length: hasher.count(),
            digest: *hasher.finalize().as_bytes(),
        })
    }
}

/// Where `bytes` end that start at `position`.
fn end_of(position: u64, bytes: &[u8]) -> Result<u64, Report<SnapshotStagingError>> {
    end_after(position, bytes.len().arch_into())
}

/// Where `length` bytes end that start at `position`.
fn end_after(position: u64, length: u64) -> Result<u64, Report<SnapshotStagingError>> {
    position
        .checked_add(length)
        .ok_or_else(|| Report::new(SnapshotStagingError::Unaddressable))
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_execution::MemoryClass;

    use super::*;
    use crate::runtime::snapshot_staging::test_area::{
        Taken, TestArea, charged, room_for_late_parts,
    };

    /// Two slots ahead of a body filled in either order, one slot between two parts and one behind
    /// the last part, which is therefore written in order.
    async fn assemble<D: StagedDestination>(
        executor: &Executor,
        header: &[u8; 6],
        mut output: StagedSnapshotWriter<D>,
    ) -> Result<D::Finished, Report<SnapshotStagingError>> {
        let first = output.leave_slot(6)?;
        let second = output.leave_slot(3)?;
        output
            .write_chunk(charged(executor, vec![7_u8; 150 * 1024]).await)
            .await?;
        let between = output.leave_slot(4)?;
        output
            .write_chunk(charged(executor, b"tail".to_vec()).await)
            .await?;
        let last = output.leave_slot(2)?;
        output
            .fill_slot(second, charged(executor, b"two".to_vec()).await)
            .await?;
        output
            .fill_slot(last, charged(executor, b"zz".to_vec()).await)
            .await?;
        output
            .fill_slot(first, charged(executor, header.to_vec()).await)
            .await?;
        output
            .fill_slot(between, charged(executor, b"four".to_vec()).await)
            .await?;
        output.finish_written(executor).await
    }

    /// An assembly written three times, for its late parts, its digest and its bytes, gives exactly
    /// the bytes, length and digest of the file it writes once.
    #[nervix_primitives::test]
    async fn an_assembly_written_again_in_order_is_the_file_it_writes_once() {
        let area = TestArea::with_mebibytes(1);
        let executor = &area.executor;
        let file = area
            .staging
            .stage(200 * 1024)
            .await
            .assured("an empty area has room");
        let file = assemble(executor, b"header", file)
            .await
            .assured("the file is written");

        let late = assemble(
            executor,
            b"header",
            StagedSnapshotWriter::late_parts(executor, room_for_late_parts(executor, 100).await),
        )
        .await
        .assured("the late parts are kept");
        assert_eq!(
            executor.memory(MemoryClass::StateRead).reserved_bytes,
            6 + 3 + 4,
            "only what is written late is kept, and the rest of its room went back"
        );
        assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
        let late = Arc::new(late);
        let measured = assemble(
            executor,
            b"header",
            StagedSnapshotWriter::in_order(Measuring::new(executor), late.clone()),
        )
        .await
        .assured("the output is measured");
        let taken = assemble(
            executor,
            b"header",
            StagedSnapshotWriter::in_order(Taken::default(), late),
        )
        .await
        .assured("the output is taken in order");

        assert_eq!(
            taken,
            std::fs::read(file.path()).assured("the artifact reads")
        );
        assert_eq!(
            measured,
            MeasuredOutput {
                length: file.length(),
                digest: file.digest(),
            }
        );
        assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
    }

    /// An assembly whose late part is not what an earlier run wrote is refused, and so is one whose
    /// slot nothing is known about: the output would hold bytes the digest does not name.
    #[nervix_primitives::test]
    async fn an_assembly_that_changes_between_its_runs_is_refused() {
        let area = TestArea::with_mebibytes(1);
        let executor = &area.executor;
        let late = assemble(
            executor,
            b"header",
            StagedSnapshotWriter::late_parts(executor, room_for_late_parts(executor, 13).await),
        )
        .await
        .assured("the late parts are kept");
        let changed = assemble(
            executor,
            b"HEADER",
            StagedSnapshotWriter::in_order(Taken::default(), Arc::new(late)),
        )
        .await
        .expect_err("another header than the one already taken is refused");
        let unknown = assemble(
            executor,
            b"header",
            StagedSnapshotWriter::in_order(Taken::default(), Arc::default()),
        )
        .await
        .expect_err("a slot nothing is known about is refused");
        for refused in [changed, unknown] {
            assert!(matches!(
                refused.current_context(),
                SnapshotStagingError::Unrepeatable
            ));
        }
    }

    /// A late part beyond the memory its caller set aside ends the run at once: it waits for no more
    /// of the class, which its owner may hold something of.
    #[nervix_primitives::test]
    async fn a_late_part_beyond_its_room_ends_the_run() {
        let area = TestArea::with_mebibytes(1);
        let executor = &area.executor;
        let room = room_for_late_parts(executor, 12).await;
        let failure = assemble(
            executor,
            b"header",
            StagedSnapshotWriter::late_parts(executor, room),
        )
        .await
        .expect_err("thirteen bytes do not fit into twelve");
        assert!(matches!(
            failure.current_context(),
            SnapshotStagingError::Admission
        ));
        assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
    }

    /// An assembly that writes in order by itself is taken as it comes, without an earlier run.
    #[nervix_primitives::test]
    async fn an_assembly_without_slots_needs_no_earlier_run() {
        let area = TestArea::with_mebibytes(1);
        let executor = &area.executor;
        let mut output = StagedSnapshotWriter::in_order(
            Measuring::new(executor),
            Arc::new(LateParts::default()),
        );
        let mut expected = Vec::new();
        for part in [b"first".to_vec(), vec![1_u8; 70 * 1024], b"last".to_vec()] {
            expected.extend_from_slice(&part);
            output
                .write_chunk(charged(executor, part).await)
                .await
                .assured("the part is measured");
        }
        let measured = output
            .finish_written(executor)
            .await
            .assured("the output is measured");
        assert_eq!(
            measured,
            MeasuredOutput {
                length: expected.len().arch_into(),
                digest: *blake3::hash(&expected).as_bytes(),
            }
        );
    }
}
