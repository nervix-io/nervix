//! One piece of an output: the bytes from one position on that the room of a single file holds.
//!
//! An output too large for the room there is gets written again for each of its pieces. Every run
//! writes the same bytes, so the pieces follow each other as one file would hold them.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Which bytes of an output one file keeps, while the rest are only counted.
//! - **Depends on.** The staged file output, which takes the kept bytes, and the room it was given.
//! - **Must not know.** What the output holds, or where its pieces go.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{io::Write, ops::Range};

use arch_into::ArchInto as _;
use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_execution::{Cancellation, Executor, Reservation};

use super::{
    SnapshotStagingError, StagedArtifact,
    encoding::{Encoded, KeptStretch},
    writer::{AdmittedBytes, EncodingDestination, StagedDestination, StagedFileOutput},
};

/// Keeps the bytes of an output that its file has room for, from one position of the output on.
pub(crate) struct PieceOutput {
    /// Where in the output the file starts.
    start: u64,
    /// The most bytes the file holds.
    room: u64,
    file: StagedFileOutput,
}

/// The bytes of a complete output from one position on, held in one file.
#[derive(Debug)]
pub(crate) struct StagedPiece {
    output_length: u64,
    file: StagedArtifact,
}

impl StagedPiece {
    /// How many bytes the complete output takes.
    pub(crate) fn output_length(&self) -> u64 {
        self.output_length
    }

    /// Whether the piece is the complete output, so its file has the output's digest.
    pub(crate) fn is_whole(&self) -> bool {
        self.file.length() == self.output_length
    }

    /// The file that holds the piece, and nothing else.
    pub(crate) fn into_file(self) -> StagedArtifact {
        self.file
    }
}

/// The part of a chunk that a piece keeps. What pays for the chunk pays for its part.
struct KeptBytes<B> {
    chunk: B,
    kept: Range<usize>,
}

impl<B: AdmittedBytes> AsRef<[u8]> for KeptBytes<B> {
    fn as_ref(&self) -> &[u8] {
        &self.chunk.as_ref()[self.kept.clone()]
    }
}

impl<B: AdmittedBytes> AdmittedBytes for KeptBytes<B> {}

/// Where the bytes an output writes from one position on belong in the piece's file.
struct Placed {
    /// Where in the file the first kept one goes.
    position: u64,
    stretch: KeptStretch,
}

impl PieceOutput {
    /// Keeps what `file`, which holds at most `room` bytes, has room for from `start` on.
    pub(super) fn new(start: u64, room: u64, file: StagedFileOutput) -> Self {
        Self { start, room, file }
    }

    /// How many bytes the piece keeps of an output that reached `position`: none before the piece
    /// starts, and never more than its room.
    fn kept_before(&self, position: u64) -> u64 {
        match position.checked_sub(self.start) {
            Some(reached) => reached.min(self.room),
            None => 0,
        }
    }

    /// Where the bytes the output writes from `position` on belong.
    fn placed(&self, position: u64) -> Placed {
        let (before, position) = match self.start.checked_sub(position) {
            Some(before) => (before, 0),
            None => (0, self.kept_before(position)),
        };
        let room = self
            .room
            .checked_sub(position)
            .verified("a position in the file lies within its room");
        Placed {
            position,
            stretch: KeptStretch { before, room },
        }
    }
}

impl StagedDestination for PieceOutput {
    type Finished = StagedPiece;

    /// What the file has no room for is counted, so the output has no bound of its own.
    fn admit_end(&self, _end: u64) -> Result<(), Report<SnapshotStagingError>> {
        Ok(())
    }

    async fn write_at(
        &mut self,
        position: u64,
        bytes: impl AdmittedBytes,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let Placed { position, stretch } = self.placed(position);
        let length: u64 = bytes.as_ref().len().arch_into();
        let start = stretch.before.min(length);
        let reached = length
            .checked_sub(start)
            .verified("no more bytes are skipped than the chunk holds");
        let end = start
            .checked_add(stretch.room.min(reached))
            .assured("a part of a chunk ends within it");
        if start == end {
            return Ok(());
        }
        let kept = KeptBytes {
            chunk: bytes,
            kept: start.arch_into()..end.arch_into(),
        };
        self.file.write_at(position, kept).await
    }

    fn left_order(&mut self) {
        self.file.left_order();
    }

    async fn finish(
        self,
        executor: &Executor,
        length: u64,
    ) -> Result<StagedPiece, Report<SnapshotStagingError>> {
        let kept = self.kept_before(length);
        Ok(StagedPiece {
            output_length: length,
            file: self.file.finish(executor, kept).await?,
        })
    }
}

impl EncodingDestination for PieceOutput {
    fn executor(&self) -> &Executor {
        self.file.executor()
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
        let Placed { position, stretch } = self.placed(position);
        self.file
            .encode_into(position, Some(stretch), maximum, charge, encode)
            .await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_execution::MemoryClass;
    use nervix_primitives::sync::Arc;

    use super::*;
    use crate::runtime::snapshot_staging::{
        LateParts, MeasuredOutput, Measuring, StagedSnapshotWriter, StagingNeed,
        test_area::{TestArea, charged, room_for_late_parts},
    };

    /// A slot ahead of everything, a chunk, an encoded part longer than one unit, a slot in the
    /// middle and a last chunk. The slots are filled at the end, the last one first.
    async fn assemble<D: EncodingDestination>(
        executor: &Executor,
        encoded_bytes: usize,
        mut output: StagedSnapshotWriter<D>,
    ) -> Result<D::Finished, Report<SnapshotStagingError>> {
        let first = output.leave_slot(9)?;
        let chunk = (0..251).collect::<Vec<u8>>();
        output.write_chunk(charged(executor, chunk).await).await?;
        let buffer = StagedSnapshotWriter::encoding_buffer_bytes(executor);
        let charge = executor
            .reserve(MemoryClass::Bulk, buffer)
            .await
            .assured("one buffer is admitted");
        output
            .encode(u64::MAX, charge, move |output, _cancellation| {
                // Writes of an odd length never end where a unit or a piece does.
                for part in 0..encoded_bytes.div_ceil(777) {
                    let written = part * 777;
                    let length = (encoded_bytes - written).min(777);
                    let value = u8::try_from(part % 251).assured("a remainder by 251 fits a byte");
                    output
                        .write_all(&vec![value; length])
                        .assured("the output takes what it is given");
                }
                Ok(())
            })
            .await?;
        let middle = output.leave_slot(5)?;
        output
            .write_chunk(charged(executor, b"the last bytes".to_vec()).await)
            .await?;
        output
            .fill_slot(middle, charged(executor, b"-mid-".to_vec()).await)
            .await?;
        output
            .fill_slot(first, charged(executor, b"-header--".to_vec()).await)
            .await?;
        output.finish_written(executor).await
    }

    fn read(file: &StagedArtifact) -> Vec<u8> {
        std::fs::read(file.path()).assured("a finished file reads")
    }

    /// Writes the output once for each piece of at most `room` bytes and puts the pieces together.
    async fn in_pieces(area: &TestArea, encoded_bytes: usize, room: u64) -> Vec<u8> {
        let mut together = Vec::new();
        loop {
            let position = together.len().arch_into();
            let reservation = area
                .staging
                .reserve_now(room)
                .assured("the area could hold a piece")
                .assured("the piece before this one gave its room back");
            let output = reservation
                .open_piece_within(position, room)
                .await
                .assured("the piece opens");
            let piece = assemble(&area.executor, encoded_bytes, output)
                .await
                .assured("the piece is written");
            assert!(!piece.is_whole(), "the output has more than one piece");
            let length = piece.output_length();
            let file = piece.into_file();
            assert!(file.length() <= room, "a piece stays within its room");
            assert_eq!(
                file.digest(),
                *blake3::hash(&read(&file)).as_bytes(),
                "a piece's file is described by its own bytes"
            );
            together.extend(read(&file));
            if together.len() == length.arch_into() {
                return together;
            }
            assert_eq!(file.length(), room, "every piece but the last is full");
        }
    }

    /// The pieces of an output, however small, are the bytes of the file it writes at once, and a
    /// measurement gives the length and digest of both.
    #[nervix_primitives::test]
    async fn the_pieces_of_an_output_are_the_file_it_writes_at_once() {
        let area = TestArea::with_mebibytes(4);
        let executor = &area.executor;
        for (encoded_bytes, rooms) in [
            (40, &[1_u64, 5, 9, 10, 300][..]),
            (150 * 1024, &[64 * 1024, 64 * 1024 + 1, 100_000][..]),
            (2 * 1024 * 1024 + 5, &[1024 * 1024][..]),
        ] {
            let whole = area
                .staging
                .reserve(3 * 1024 * 1024)
                .await
                .assured("the area could hold the whole output")
                .open_piece(0)
                .await
                .assured("the piece opens");
            let whole = assemble(executor, encoded_bytes, whole)
                .await
                .assured("the output is written");
            assert!(whole.is_whole(), "one file holds the whole output");
            let file = whole.into_file();
            let expected = read(&file);

            let room = room_for_late_parts(executor, 100).await;
            let late = StagedSnapshotWriter::late_parts(executor, room);
            let late = assemble(executor, encoded_bytes, late)
                .await
                .assured("the late parts are kept");
            let measured = StagedSnapshotWriter::in_order(Measuring::new(executor), Arc::new(late));
            let measured = assemble(executor, encoded_bytes, measured)
                .await
                .assured("the output is measured");
            assert_eq!(
                measured,
                MeasuredOutput {
                    length: file.length(),
                    digest: file.digest(),
                }
            );
            let counted = assemble(executor, encoded_bytes, area.staging.count())
                .await
                .assured("the output is counted");
            assert_eq!(counted, file.length());

            for room in rooms {
                assert!(
                    in_pieces(&area, encoded_bytes, *room).await == expected,
                    "pieces of {room} bytes hold other bytes than the file of the whole output"
                );
            }
        }
        assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
        assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
    }

    /// A piece fills the blocks its room covers, whatever part of them it was asked for. So only the
    /// last piece of an output ends within a block.
    #[nervix_primitives::test]
    async fn a_piece_fills_the_blocks_of_its_room() {
        const MIB: u64 = 1024 * 1024;
        let area = TestArea::with_mebibytes(3);
        for (asked, kept) in [(5, MIB), (MIB, MIB), (MIB + 1, 2 * MIB)] {
            let output = area
                .staging
                .reserve(asked)
                .await
                .assured("the area could hold the piece")
                .open_piece(0)
                .await
                .assured("the piece opens");
            let piece = assemble(&area.executor, 2 * 1024 * 1024 + 5, output)
                .await
                .assured("the piece is written");
            assert!(!piece.is_whole());
            assert_eq!(piece.into_file().length(), kept);
        }
    }

    /// An encoder that fails leaves a measurement nobody can finish, so half of its bytes never end
    /// up in a digest.
    #[nervix_primitives::test]
    async fn a_measurement_ends_with_the_encoder_that_failed() {
        let area = TestArea::with_mebibytes(1);
        let executor = &area.executor;
        let mut output = StagedSnapshotWriter::in_order(
            Measuring::new(executor),
            Arc::new(LateParts::default()),
        );
        let refused = output
            .encode(
                u64::MAX,
                executor.charge_nothing(MemoryClass::Bulk),
                |output, _cancellation| {
                    output
                        .write_all(b"half of ")
                        .assured("the measurement takes what it is given");
                    Err::<(), _>(Report::new(SnapshotStagingError::Encode))
                },
            )
            .await
            .expect_err("the encoder failed");
        assert!(matches!(
            refused.current_context(),
            SnapshotStagingError::Encode
        ));
        let unfinished = output
            .finish_written(executor)
            .await
            .expect_err("a measurement without all of its bytes names nothing");
        assert!(matches!(
            unfinished.current_context(),
            SnapshotStagingError::Execution
        ));
    }

    /// An operation whose claim keeps a small part of the area is always given a file: a whole one
    /// while the area has the room, a smaller one while it has some, and its own part otherwise.
    #[nervix_primitives::test]
    async fn a_claim_always_has_room_for_one_more_piece() {
        const MIB: u64 = 1024 * 1024;
        let area = TestArea::with_mebibytes(16);
        let claim = area
            .staging
            .claim(StagingNeed::of_file(4 * MIB))
            .await
            .assured("an empty area promises the room");
        claim.call_in().await;
        let archive = claim
            .hold_now(2 * MIB)
            .assured("the claim covers the file")
            .assured("nothing borrowed the claim's room");

        let room_for = |bytes| {
            claim
                .hold_most_now(bytes)
                .assured("a claim with a block left always has room")
                .bytes()
        };
        assert_eq!(room_for(5), 5, "a small file takes the claim's own room");
        assert_eq!(room_for(12 * MIB), 12 * MIB, "the area has the whole room");
        assert_eq!(room_for(12 * MIB + 1), 6 * MIB, "it has half of 13 blocks");

        let others = area
            .staging
            .reserve(12 * MIB)
            .await
            .assured("the rest of the area is free");
        assert_eq!(
            room_for(12 * MIB),
            2 * MIB,
            "a full area leaves the claim's own room"
        );
        assert_eq!(room_for(0), 0);
        drop(others);
        drop(archive);
        assert_eq!(room_for(16 * MIB), 8 * MIB);
    }
}
