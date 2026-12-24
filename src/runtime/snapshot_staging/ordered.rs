//! What an assembly writes, brought into strict order for an output that takes bytes only that way,
//! such as a digest or the chunks of a stored checkpoint.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The parts an assembly writes only after what follows them, as one run of it left
//!   them, their place in the next run, and the length and digest of an output kept nowhere.
//! - **Depends on.** The staged writer's destination contract, and the executor that charges the
//!   parts kept between two runs.
//! - **Must not know.** What the assembly holds, or where its bytes go.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{collections::BTreeMap, future::Future};

use arch_into::ArchInto as _;
/// Non-security BLAKE3: names the content of a checkpoint this node assembles; its owner scopes it.
use blake3::Hasher;
use error_stack::{Report, ResultExt as _};
use nervix_execution::{COOPERATIVE_UNIT_BYTES, ChargedBytes, Executor, MemoryClass, yield_unit};
use nervix_primitives::sync::Arc;

use super::{
    SnapshotStagingError,
    writer::{AdmittedBytes, StagedDestination, StagedSnapshotWriter},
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

    /// The bytes of the parts it writes only after what follows them, such as a header that counts
    /// it, and zero for a checkpoint written in order.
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

/// Keeps nothing of an output but its late parts, charged to the state-read class through the
/// executor of the operation that writes the output again.
pub(crate) struct LatePartsOutput {
    late: LateParts,
    /// Where the bytes written so far end.
    end: u64,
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
#[derive(Default)]
pub(crate) struct Measuring {
    /// Non-security BLAKE3: names the content of the measured output.
    hasher: Box<Hasher>,
}

impl StagedSnapshotWriter<LatePartsOutput> {
    /// A writer that keeps only the parts an assembly writes late, charged through `executor`.
    pub(crate) fn late_parts(executor: &Executor) -> Self {
        Self::writing_to(LatePartsOutput {
            late: LateParts::default(),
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
            let kept = self
                .executor
                .charge_owned(MemoryClass::StateRead, bytes.to_vec())
                .await
                .change_context(SnapshotStagingError::Admission)?;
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

impl<O: OrderedOutput> InOrder<O> {
    /// Hands the output the late parts between what it took and `position`.
    async fn fill_slots(&mut self, position: u64) -> Result<(), Report<SnapshotStagingError>> {
        let late = Arc::clone(&self.late);
        while self.taken < position {
            nervix_primitives::task::consume_budget().await;
            let Some(part) = late.0.get(&self.taken) else {
                return Err(Report::new(SnapshotStagingError::Unrepeatable));
            };
            self.take(part.as_ref()).await?;
        }
        Ok(())
    }

    async fn take(&mut self, bytes: &[u8]) -> Result<(), Report<SnapshotStagingError>> {
        self.output.take(bytes).await?;
        self.taken = end_of(self.taken, bytes)?;
        Ok(())
    }
}

impl OrderedOutput for Measuring {
    type Finished = MeasuredOutput;

    async fn take(&mut self, bytes: &[u8]) -> Result<(), Report<SnapshotStagingError>> {
        for unit in bytes.chunks(COOPERATIVE_UNIT_BYTES.arch_into()) {
            nervix_primitives::task::consume_budget().await;
            self.hasher.update(unit);
            yield_unit().await;
        }
        Ok(())
    }

    async fn finish(self) -> Result<MeasuredOutput, Report<SnapshotStagingError>> {
        Ok(MeasuredOutput {
            length: self.hasher.count(),
            digest: *self.hasher.finalize().as_bytes(),
        })
    }
}

/// Where `bytes` end that start at `position`.
fn end_of(position: u64, bytes: &[u8]) -> Result<u64, Report<SnapshotStagingError>> {
    position
        .checked_add(bytes.len().arch_into())
        .ok_or_else(|| Report::new(SnapshotStagingError::Unaddressable))
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;
    use crate::runtime::snapshot_staging::test_area::{Taken, TestArea, charged};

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
            StagedSnapshotWriter::late_parts(executor),
        )
        .await
        .assured("the late parts are kept");
        assert_eq!(
            executor.memory(MemoryClass::StateRead).reserved_bytes,
            6 + 3 + 4,
            "only what is written late is kept"
        );
        assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
        let late = Arc::new(late);
        let measured = assemble(
            executor,
            b"header",
            StagedSnapshotWriter::in_order(Measuring::default(), late.clone()),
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
            StagedSnapshotWriter::late_parts(executor),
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

    /// An assembly that writes in order by itself is taken as it comes, without an earlier run.
    #[nervix_primitives::test]
    async fn an_assembly_without_slots_needs_no_earlier_run() {
        let area = TestArea::with_mebibytes(1);
        let executor = &area.executor;
        let mut output =
            StagedSnapshotWriter::in_order(Measuring::default(), Arc::new(LateParts::default()));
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
