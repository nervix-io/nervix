//! One output a node serves whose bytes lie in parts of several volumes: what its operation
//! captured or received stays where it was written, and one more volume holds the frame around it.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The order of the parts, the check that each is read back as it was written, the
//!   length and digest of the whole, and its sequential readers.
//! - **Depends on.** The volumes the parts lie in, and the executor that admits and charges the
//!   reads.
//! - **Must not know.** What the parts and the frame mean, or who reads the output.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use arch_into::ArchInto as _;
/// Non-security BLAKE3: assembly digests check content; the selected owner scopes it.
use blake3::Hasher;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{ChargedBytes, DataKind, Executor};
use nervix_primitives::sync::Arc;

use super::{
    SnapshotStagingError, StagedVolume, StagedVolumeWriter, VolumePart, writer::AdmittedBytes,
};

/// One part of an output and the volume it lies in.
#[derive(Debug)]
struct PlacedPart {
    volume: Arc<StagedVolume>,
    part: VolumePart,
}

/// Where a reader of consecutive parts goes on.
#[derive(Debug, Clone, Copy, Default)]
struct PartPosition {
    /// The part, by its place in the output.
    index: usize,
    /// How much of it was read.
    read: u64,
}

/// An output being put together in its final order.
pub(crate) struct StagedAssemblyBuilder {
    frame: StagedVolumeWriter,
    parts: Vec<PendingPart>,
    length: u64,
}

/// A part whose place in the output is known.
enum PendingPart {
    /// The next part of the frame, whose volume still grows.
    Frame(VolumePart),
    Placed(PlacedPart),
}

impl StagedAssemblyBuilder {
    /// An output whose own bytes go into `frame`, which may already hold parts placed through
    /// [`Self::place_frame`].
    pub(crate) fn around(frame: StagedVolumeWriter) -> Self {
        Self {
            frame,
            parts: Vec::new(),
            length: 0,
        }
    }

    fn grown_by(&self, length: u64) -> Result<u64, Report<SnapshotStagingError>> {
        self.length
            .checked_add(length)
            .ok_or_else(|| Report::new(SnapshotStagingError::Unaddressable))
    }

    /// Writes `bytes` into the frame, behind everything placed or written before them.
    pub(crate) async fn write(
        &mut self,
        bytes: impl AdmittedBytes,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let length = self.grown_by(bytes.as_ref().len().arch_into())?;
        self.frame.extend(bytes).await?;
        self.length = length;
        Ok(())
    }

    /// Places `part`, which lies in `volume`, behind everything placed or written before it.
    pub(crate) fn place(
        &mut self,
        volume: Arc<StagedVolume>,
        part: VolumePart,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let length = self.grown_by(part.length)?;
        self.close_frame_part();
        self.parts
            .push(PendingPart::Placed(PlacedPart { volume, part }));
        self.length = length;
        Ok(())
    }

    /// Places `part`, which already lies in this output's own frame volume, behind everything
    /// placed or written before it.
    pub(crate) fn place_frame(
        &mut self,
        part: VolumePart,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let length = self.grown_by(part.length)?;
        self.close_frame_part();
        if part.length > 0 {
            self.parts.push(PendingPart::Frame(part));
        }
        self.length = length;
        Ok(())
    }

    fn close_frame_part(&mut self) {
        let part = self.frame.close_part();
        if part.length > 0 {
            self.parts.push(PendingPart::Frame(part));
        }
    }

    /// Completes the output. It is read once, one bulk chunk at a time charged through `executor`:
    /// every part must be read back as it was written, and the whole gets its digest.
    pub(crate) async fn finish(
        mut self,
        executor: &Executor,
    ) -> Result<StagedAssembly, Report<SnapshotStagingError>> {
        self.close_frame_part();
        let frame = self.frame.finish().await?.map(Arc::new);
        let mut parts = Vec::with_capacity(self.parts.len());
        for pending in self.parts {
            let placed = match (pending, &frame) {
                (PendingPart::Placed(placed), _) => placed,
                (PendingPart::Frame(part), Some(frame)) => PlacedPart {
                    volume: frame.clone(),
                    part,
                },
                (PendingPart::Frame(_), None) => {
                    return Err(Report::new(SnapshotStagingError::Encode));
                }
            };
            parts.push(placed);
        }
        let parts: Arc<[PlacedPart]> = Arc::from(parts);
        let digest = verified_digest(parts.clone(), executor).await?;
        Ok(StagedAssembly {
            parts,
            length: self.length,
            digest,
            executor: executor.clone(),
        })
    }
}

/// The digest of `parts` read one behind the other, once each was read back as it was written.
/// Non-security BLAKE3: checks this node's own staging files.
async fn verified_digest(
    parts: Arc<[PlacedPart]>,
    executor: &Executor,
) -> Result<[u8; 32], Report<SnapshotStagingError>> {
    let kind = executor.working_data_kind(DataKind::Source);
    let block_bytes = executor
        .limits()
        .bulk_chunk_bytes
        .as_u64()
        .min(executor.budget_capacity(kind));
    let charge = executor
        .reserve(kind, block_bytes.max(1))
        .await
        .change_context(SnapshotStagingError::Admission)?;
    executor
        .run_blocking(charge, move |_charge, cancellation| {
            let mut block = vec![
                0_u8;
                usize::try_from(block_bytes).assured(
                    "the validated bulk chunk fits the node address width"
                )
            ];
            let mut whole = Hasher::new();
            for placed in parts.iter() {
                let mut content = Hasher::new();
                let mut read = 0_u64;
                while read < placed.part.length {
                    cancellation
                        .check()
                        .change_context(SnapshotStagingError::Cancelled)?;
                    let length = placed.read_block(read, &mut block)?;
                    let bytes = &block[..length];
                    whole.update(bytes);
                    content.update(bytes);
                    read = placed.advanced(read, length);
                }
                if *content.finalize().as_bytes() != placed.part.digest {
                    return Err(Report::new(SnapshotStagingError::DigestMismatch));
                }
            }
            Ok(*whole.finalize().as_bytes())
        })
        .await
        .change_context(SnapshotStagingError::Execution)?
}

impl PlacedPart {
    /// Reads into the start of `into` what the part holds behind its first `read` bytes, and
    /// answers how much that was.
    fn read_block(
        &self,
        read: u64,
        into: &mut [u8],
    ) -> Result<usize, Report<SnapshotStagingError>> {
        let left = self
            .part
            .length
            .checked_sub(read)
            .verified("a reader leaves a part once it read all of it");
        let length = match usize::try_from(left) {
            Ok(left) => left.min(into.len()),
            // More is left than any buffer holds.
            Err(_) => into.len(),
        };
        let position = self
            .part
            .position
            .checked_add(read)
            .verified("a part ends within its volume");
        self.volume.read_at(position, &mut into[..length])?;
        Ok(length)
    }

    fn advanced(&self, read: u64, length: usize) -> u64 {
        let length: u64 = length.arch_into();
        read.checked_add(length)
            .verified("a block ends within its part")
    }
}

/// One complete output. It keeps the volumes its parts lie in, and their room, until it is dropped.
#[derive(Debug)]
pub(crate) struct StagedAssembly {
    parts: Arc<[PlacedPart]>,
    length: u64,
    digest: [u8; 32],
    executor: Executor,
}

impl StagedAssembly {
    pub(crate) fn length(&self) -> u64 {
        self.length
    }

    /// The BLAKE3 digest of the whole output.
    pub(crate) fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// A reader of its own over the output, from its first byte.
    pub(crate) fn reader(&self) -> StagedAssemblyReader {
        StagedAssemblyReader {
            parts: self.parts.clone(),
            next: PartPosition::default(),
            remaining: self.length,
            executor: self.executor.clone(),
            charge: DataKind::Source,
        }
    }
}

/// One sequential reader over parts of volumes, one behind the other.
pub(crate) struct StagedAssemblyReader {
    parts: Arc<[PlacedPart]>,
    next: PartPosition,
    remaining: u64,
    executor: Executor,
    charge: DataKind,
}

/// One chunk and where the reader goes on behind it.
struct ReadChunk {
    bytes: ChargedBytes,
    next: PartPosition,
}

impl StagedAssemblyReader {
    /// A reader over one part of `volume`, whose chunks are charged through `executor`.
    pub(crate) fn of_part(
        volume: Arc<StagedVolume>,
        part: VolumePart,
        executor: &Executor,
        charge: DataKind,
    ) -> Self {
        Self {
            parts: Arc::from(vec![PlacedPart { volume, part }]),
            next: PartPosition::default(),
            remaining: part.length,
            executor: executor.clone(),
            charge,
        }
    }

    /// Reads the next chunk of at most `limit` bytes, however many parts it spans. It is charged to
    /// the reader's kind of work for as long as the caller holds it. Absent at end of file.
    pub(crate) async fn next_chunk(
        &mut self,
        limit: u64,
    ) -> Result<Option<ChargedBytes>, Report<SnapshotStagingError>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let kind = self.executor.working_data_kind(self.charge);
        let length = self
            .remaining
            .min(limit.max(1))
            .min(self.executor.budget_capacity(kind).max(1));
        let charge = self
            .executor
            .reserve(kind, length)
            .await
            .change_context(SnapshotStagingError::Admission)?;
        let parts = self.parts.clone();
        let from = self.next;
        let chunk = self
            .executor
            .run_blocking(charge, move |charge, cancellation| {
                cancellation
                    .check()
                    .change_context(SnapshotStagingError::Cancelled)?;
                let size: usize = length.arch_into();
                let mut bytes = vec![0_u8; size];
                let next = read_across(&parts, from, &mut bytes)?;
                Ok::<_, Report<SnapshotStagingError>>(ReadChunk {
                    bytes: ChargedBytes::from_owned(bytes, charge),
                    next,
                })
            })
            .await
            .change_context(SnapshotStagingError::Execution)??;
        self.next = chunk.next;
        self.remaining = self
            .remaining
            .checked_sub(length)
            .verified("the chunk length was capped at the bytes that remain");
        Ok(Some(chunk.bytes))
    }
}

/// Fills `into` with what `parts` hold from `from` on, and answers where the bytes behind it begin.
fn read_across(
    parts: &[PlacedPart],
    from: PartPosition,
    into: &mut [u8],
) -> Result<PartPosition, Report<SnapshotStagingError>> {
    let mut at = from;
    let mut filled = 0;
    while filled < into.len() {
        let Some(placed) = parts.get(at.index) else {
            return Err(Report::new(SnapshotStagingError::Read));
        };
        if at.read == placed.part.length {
            at = PartPosition {
                index: at
                    .index
                    .checked_add(1)
                    .assured("the parts of one output fit in memory"),
                read: 0,
            };
            continue;
        }
        let length = placed.read_block(at.read, &mut into[filled..])?;
        at.read = placed.advanced(at.read, length);
        filled = filled
            .checked_add(length)
            .verified("a block ends within the buffer it was read into");
    }
    Ok(at)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::io::{Seek as _, SeekFrom, Write as _};

    use super::*;
    use crate::runtime::snapshot_staging::test_area::{TestArea, charged};

    /// The bytes a reader hands out, and how large each chunk was.
    async fn read_all(mut reader: StagedAssemblyReader, limit: u64) -> (Vec<u8>, Vec<usize>) {
        let mut bytes = Vec::new();
        let mut lengths = Vec::new();
        while let Some(chunk) = reader.next_chunk(limit).await.assured("the output reads") {
            lengths.push(chunk.len());
            bytes.extend_from_slice(chunk.as_ref());
        }
        (bytes, lengths)
    }

    /// One volume that holds `parts`.
    async fn volume_of<const N: usize>(
        area: &TestArea,
        parts: [&[u8]; N],
    ) -> (Arc<StagedVolume>, [VolumePart; N]) {
        let mut volume = area.staging.volume();
        let mut placed = Vec::new();
        for part in parts {
            placed.push(
                volume
                    .append(charged(&area.executor, part.to_vec()).await)
                    .await
                    .assured("the part is written"),
            );
        }
        let volume = volume
            .finish()
            .await
            .assured("the volume completes")
            .assured("a volume with parts has a file");
        (
            Arc::new(volume),
            placed.try_into().assured("each part was placed once"),
        )
    }

    /// Parts of two volumes, placed in another order than they were written in, and the frame
    /// around them read as one output with one digest, in chunks that end wherever the caller asks.
    #[nervix_primitives::test]
    async fn an_output_reads_its_parts_in_the_order_they_were_placed() {
        let area = TestArea::with_mebibytes(8);
        let large = vec![5_u8; 150 * 1024];
        let (left, [data, descriptor]) = volume_of(&area, [&large, b"descriptor"]).await;
        let (right, [other]) = volume_of(&area, [b"other"]).await;

        let mut builder = StagedAssemblyBuilder::around(area.staging.volume());
        for bytes in [b"head".to_vec(), Vec::new(), b"er".to_vec()] {
            builder
                .write(charged(&area.executor, bytes).await)
                .await
                .assured("the frame is written");
        }
        builder
            .place(left.clone(), descriptor)
            .assured("the output addresses the part");
        builder
            .place(left, data)
            .assured("the output addresses the part");
        builder
            .write(charged(&area.executor, b"between".to_vec()).await)
            .await
            .assured("the frame goes on");
        builder
            .place(right.clone(), other)
            .assured("the output addresses the part");
        builder
            .write(charged(&area.executor, b"end".to_vec()).await)
            .await
            .assured("the frame ends");
        let mut expected = b"headerdescriptor".to_vec();
        expected.extend_from_slice(&large);
        expected.extend_from_slice(b"betweenotherend");
        let expected_length: u64 = expected.len().arch_into();
        assert_eq!(builder.length, expected_length);
        let assembly = builder
            .finish(&area.executor)
            .await
            .assured("every part is read back as it was written");

        assert_eq!(area.files(), 3, "two volumes and the frame, and no copy");
        assert_eq!(assembly.length(), expected_length);
        assert_eq!(assembly.digest(), *blake3::hash(&expected).as_bytes());
        for limit in [7, 64 * 1024, u64::MAX] {
            let (bytes, lengths) = read_all(assembly.reader(), limit).await;
            assert_eq!(bytes, expected);
            let (_, full) = lengths.split_last().assured("the output is not empty");
            for length in full {
                let length: u64 = (*length).arch_into();
                assert_eq!(length, limit, "a chunk goes on in the next part");
            }
        }
        let (bytes, _) = read_all(
            StagedAssemblyReader::of_part(right, other, &area.executor, DataKind::Source),
            64 * 1024,
        )
        .await;
        assert_eq!(bytes, b"other");
        assert_eq!(area.executor.data_memory().total_bytes, 0);
        drop(assembly);
        assert_eq!(area.files(), 0);
        assert!(area.has_room_for(8));
    }

    /// Bytes that changed on disk after they were written never become part of an output.
    #[nervix_primitives::test]
    async fn an_output_refuses_a_part_that_changed_on_disk() {
        let area = TestArea::with_mebibytes(4);
        let (volume, [first, second]) = volume_of(&area, [b"first", b"second"]).await;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(volume.path())
            .assured("the volume opens");
        file.seek(SeekFrom::Start(second.position))
            .assured("the volume has a second part");
        file.write_all(b"S").assured("the byte is changed");

        let mut builder = StagedAssemblyBuilder::around(area.staging.volume());
        builder
            .place(volume.clone(), first)
            .assured("the output addresses the part");
        let untouched = builder.finish(&area.executor).await;
        assert!(untouched.is_ok(), "the first part is what was written");

        let mut builder = StagedAssemblyBuilder::around(area.staging.volume());
        builder
            .write(charged(&area.executor, b"header".to_vec()).await)
            .await
            .assured("the frame is written");
        builder
            .place(volume, second)
            .assured("the output addresses the part");
        let refused = builder
            .finish(&area.executor)
            .await
            .expect_err("the second part changed");
        assert!(matches!(
            refused.current_context(),
            SnapshotStagingError::DigestMismatch
        ));
        assert_eq!(area.executor.data_memory().total_bytes, 0);
    }

    /// Parts received into the frame volume beforehand are placed in archive order beside the
    /// frame's own bytes, keeping one staging file for all of them.
    #[nervix_primitives::test]
    async fn parts_already_in_the_frame_volume_share_its_one_file() {
        let area = TestArea::with_mebibytes(2);
        let mut frame = area.staging.volume();
        let first = frame
            .append(charged(&area.executor, b"first".to_vec()).await)
            .await
            .assured("the first received part writes");
        let second = frame
            .append(charged(&area.executor, b"second".to_vec()).await)
            .await
            .assured("the second received part writes");

        let mut builder = StagedAssemblyBuilder::around(frame);
        builder
            .write(charged(&area.executor, b"head-".to_vec()).await)
            .await
            .assured("the frame header writes");
        builder
            .place_frame(second)
            .assured("the second received part is placed first");
        builder
            .write(charged(&area.executor, b"-mid-".to_vec()).await)
            .await
            .assured("the frame middle writes");
        builder
            .place_frame(first)
            .assured("the first received part is placed second");
        builder
            .write(charged(&area.executor, b"-tail".to_vec()).await)
            .await
            .assured("the frame tail writes");
        let assembly = builder
            .finish(&area.executor)
            .await
            .assured("every part verifies in archive order");

        let expected = b"head-second-mid-first-tail";
        assert_eq!(area.files(), 1, "received parts and frame share one file");
        assert!(area.has_room_for(1), "all small parts share one block");
        let (bytes, _) = read_all(assembly.reader(), 16).await;
        assert_eq!(bytes, expected);
        assert_eq!(assembly.digest(), *blake3::hash(expected).as_bytes());
        drop(assembly);
        assert_eq!(area.files(), 0);
        assert!(area.has_room_for(2));
    }
}
