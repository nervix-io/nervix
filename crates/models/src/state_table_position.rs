//! Where an ordered read of a state table stands, named by the values of the row it examined last.
//!
//! Layer: vocabulary.
//! - **Owns.** The order a state table is read in, the position of a branch key and of a row in that
//!   order, which kind of position the rows of each table have, and the positions the rows of one
//!   page take.
//! - **Depends on.** The state tables, execution units, timestamps, serialization and hexadecimal
//!   text.
//! - **Must not know.** A table's columns, how a key's values are written into its position, where
//!   state is held, owners, transport or how a continuation is sealed.
//!
//! A state table is read lane by lane, each lane branch by branch in the order of the branch keys,
//! and each branch row by row in the order its kind of state gives its rows. A position is made of
//! those values and never of a count of rows, so rows that appear or go while an operator reads do
//! not move it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the boundary declared above")
)]

use std::{fmt, ops::Range};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{ProcessorStateSection, StateTable, StateTableRef, Timestamp, Unit};

/// Maximum length in bytes of a WASM guest's opaque state-scan continuation position.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "matches MAX_STATE_SCAN_POSITION_BYTES in nervix-wasm-protocol so sealed \
                  continuation tokens stay bounded"
    )
)]
pub const MAX_GUEST_ROW_POSITION_BYTES: usize = 1024;

/// One stretch of a state table that is read in key order. A read takes the lanes of a table in
/// this order, and each one to its end before the next.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum StateTableLane {
    /// The branches one execution unit answers for. Partitions are read by their number.
    Unit(Unit),
    /// The branches of every unit as one sequence by key. It is the only lane of a read that began
    /// while keys an external system places were moving between units, since such a key names no
    /// unit it moves to.
    Merged,
}

/// A branch key's position in the order of its schema: the key's values, written so that two
/// positions compare as their keys do and are equal for one key alone.
///
/// The bytes hold every value of the key, sensitive ones included, so the `Debug` text says only
/// how many there are.
#[derive(
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(transparent)]
pub struct BranchKeyPosition(#[serde(with = "position_hex")] Vec<u8>);

impl BranchKeyPosition {
    /// The position whose bytes the key order wrote.
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for BranchKeyPosition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "BranchKeyPosition({} bytes)", self.0.len())
    }
}

mod position_hex {
    use serde::{Deserialize as _, Deserializer, Serializer, de::Error as _};

    pub(super) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&faster_hex::hex_string(bytes))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(deserializer)?;
        let mut bytes = vec![0; text.len().div_ceil(2)];
        faster_hex::hex_decode(text.as_bytes(), &mut bytes).map_err(D::Error::custom)?;
        Ok(bytes)
    }
}

/// A row a reorderer holds, by the output route that holds it and its arrival in the branch.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(deny_unknown_fields)]
pub struct HeldRowPosition {
    pub route: u32,
    pub arrival: u64,
}

/// A digest of the values of a key a deduplicator remembers. It tells the key from every other one
/// its branch first saw at the same time, and orders them.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(transparent)]
pub struct SeenKeyDigest([u8; Self::BYTES]);

impl SeenKeyDigest {
    /// Keys of one branch and one time share a digest of this length by chance once in 2^128.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a state table position names a remembered key by a digest of 16 bytes"
        )
    )]
    pub const BYTES: usize = 16;

    pub const fn new(digest: [u8; Self::BYTES]) -> Self {
        Self(digest)
    }
}

/// A key a deduplicator remembers, by the time its branch first saw it and by a digest of its
/// values.
///
/// Both belong to the key alone. Neither changes when the branch forgets the keys around it or
/// learns others, whatever order it keeps them in.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(deny_unknown_fields)]
pub struct SeenKeyPosition {
    pub seen_at: Timestamp,
    pub key: SeenKeyDigest,
}

/// An opaque position returned by a WASM guest's `nervix_scan_state_table`, paired with a
/// monotonic per-branch scan step ordinal so ordered-read checks can verify strict forward
/// progress without interpreting the guest's bytes.
///
/// The guest's position bytes may reflect guest state, so `Debug` prints only the step and length.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestRowPosition {
    pub step: u64,
    #[serde(with = "position_hex")]
    position: Vec<u8>,
}

impl GuestRowPosition {
    /// Builds a guest row position if `position` fits within [`MAX_GUEST_ROW_POSITION_BYTES`].
    pub fn new(step: u64, position: Vec<u8>) -> Option<Self> {
        (position.len() <= MAX_GUEST_ROW_POSITION_BYTES).then_some(Self { step, position })
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.position
    }
}

impl fmt::Debug for GuestRowPosition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "GuestRowPosition(step={}, {} bytes)",
            self.step,
            self.position.len()
        )
    }
}

/// Position metadata for one row emitted from a WASM guest's state-table scan batch.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[serde(deny_unknown_fields)]
pub struct GuestBatchRow {
    /// Monotonic 1-based scan step within this branch's read.
    pub step: u64,
    /// 0-based index of this row within that scan batch.
    pub row_in_batch: u32,
    /// Set on the last row of a non-final guest scan batch to the opaque `next_position` returned
    /// by the guest; `None` on interior rows of a batch or on the final batch of the branch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_end: Option<GuestRowPosition>,
}

/// A row's position among the rows its branch keeps: a value the row holds for as long as it
/// exists. A kind of state that keeps one row for each branch needs none.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum StateTableRowPosition {
    /// A row a window retains, by the sequence number its branch admitted it under.
    Sequence(u64),
    /// An accumulator a window keeps, by its index among those its plan declares.
    Accumulator(u32),
    /// A record a correlator holds, by its number among the records its side ever held.
    HeldRecord(u64),
    HeldRow(HeldRowPosition),
    SeenKey(SeenKeyPosition),
    /// An opaque continuation position returned by a WASM guest's table scan.
    Guest(GuestRowPosition),
}

impl StateTableRowPosition {
    /// Whether this row stands after `earlier` in their branch. Rows of two kinds of state have no
    /// order.
    fn follows(&self, earlier: &Self) -> bool {
        match (self, earlier) {
            (Self::Sequence(row), Self::Sequence(earlier))
            | (Self::HeldRecord(row), Self::HeldRecord(earlier)) => row > earlier,
            (Self::Accumulator(row), Self::Accumulator(earlier)) => row > earlier,
            (Self::HeldRow(row), Self::HeldRow(earlier)) => row > earlier,
            (Self::SeenKey(row), Self::SeenKey(earlier)) => row > earlier,
            (Self::Guest(row), Self::Guest(earlier)) => row.step > earlier.step,
            _ => false,
        }
    }
}

/// Which rows of one branch a read has examined.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum StateTableBranchRows {
    /// Every row the branch kept when its turn came.
    All,
    /// The rows up to and including this one.
    Through(StateTableRowPosition),
}

impl StateTableBranchRows {
    /// Whether these are more rows of a branch than `fewer`.
    pub fn exceed(&self, fewer: &Self) -> bool {
        match (self, fewer) {
            (_, Self::All) => false,
            (Self::All, Self::Through(_)) => true,
            (Self::Through(row), Self::Through(earlier)) => row.follows(earlier),
        }
    }
}

/// The last branch of a lane a read examined, and which of its rows.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[serde(deny_unknown_fields)]
pub struct StateTableBranchPosition {
    /// The branch, or nothing for unparametrized work.
    pub branch: Option<BranchKeyPosition>,
    pub rows: StateTableBranchRows,
}

impl StateTableBranchPosition {
    /// Whether a read that came here has examined more of its lane than one that came to
    /// `earlier`. A parametrized and an unparametrized position have no order, since no state has
    /// both.
    pub fn follows(&self, earlier: &Self) -> bool {
        match (&self.branch, &earlier.branch) {
            (Some(branch), Some(previous)) if branch != previous => branch > previous,
            (Some(_), Some(_)) | (None, None) => self.rows.exceed(&earlier.rows),
            (Some(_), None) | (None, Some(_)) => false,
        }
    }
}

/// How far into one lane a read has come.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum StateTableReach {
    /// To the lane's end.
    End,
    /// Through this branch, and through every branch before it.
    Branch(StateTableBranchPosition),
}

/// Where a read of a state table continues: after everything its last reply examined.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[serde(deny_unknown_fields)]
pub struct StateTablePosition {
    pub lane: StateTableLane,
    pub reached: StateTableReach,
}

/// The positions of the rows of one page, in the page's order.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum StateTableRowPositions {
    /// Each branch keeps one row, which the branch alone names.
    OnePerBranch,
    Sequences(Vec<u64>),
    Accumulators(Vec<u32>),
    HeldRecords(Vec<u64>),
    HeldRows(Vec<HeldRowPosition>),
    SeenKeys(Vec<SeenKeyPosition>),
    /// Rows from one or more WASM guest scan batches; continuation tokens only seal batch
    /// boundaries (`batch_end`).
    GuestRows(Vec<GuestBatchRow>),
}

impl StateTableRowPositions {
    /// Whether the rows of `table` have positions of this kind. The match names every table, so a
    /// new one does not compile until it says.
    pub fn are_of(&self, table: StateTable) -> bool {
        match table {
            StateTable::Record
            | StateTable::Section(ProcessorStateSection::Header | ProcessorStateSection::State) => {
                matches!(self, Self::OnePerBranch)
            }
            StateTable::Section(ProcessorStateSection::Rows) => matches!(self, Self::Sequences(_)),
            StateTable::Section(ProcessorStateSection::Accumulators) => {
                matches!(self, Self::Accumulators(_))
            }
            StateTable::Section(ProcessorStateSection::Left | ProcessorStateSection::Right) => {
                matches!(self, Self::HeldRecords(_))
            }
            StateTable::Section(ProcessorStateSection::Pending) => {
                matches!(self, Self::HeldRows(_))
            }
            StateTable::Section(ProcessorStateSection::Keys) => matches!(self, Self::SeenKeys(_)),
        }
    }

    /// Whether the rows of `table` (static built-in or guest-declared WASM table) have positions
    /// of this kind.
    pub fn are_of_ref(&self, table: &StateTableRef) -> bool {
        match table.table() {
            Some(static_table) => self.are_of(static_table),
            None => matches!(self, Self::GuestRows(_)),
        }
    }

    /// Whether `rows` of the page, all of one branch, stand in the order of their branch, each
    /// after the one before it. A branch that keeps one row has no second one to stand there, and
    /// a row the page does not have stands nowhere.
    pub fn ascend(&self, rows: Range<usize>) -> bool {
        fn ascending<P: Ord>(positions: &[P], rows: Range<usize>) -> bool {
            match positions.get(rows) {
                Some(positions) => positions.is_sorted_by(|earlier, later| earlier < later),
                None => false,
            }
        }
        match self {
            Self::OnePerBranch => rows.len() <= 1,
            Self::Sequences(positions) | Self::HeldRecords(positions) => ascending(positions, rows),
            Self::Accumulators(positions) => ascending(positions, rows),
            Self::HeldRows(positions) => ascending(positions, rows),
            Self::SeenKeys(positions) => ascending(positions, rows),
            Self::GuestRows(positions) => match positions.get(rows) {
                Some(slice) => {
                    slice.is_sorted_by(|earlier, later| {
                        (earlier.step, earlier.row_in_batch) < (later.step, later.row_in_batch)
                    }) && slice.iter().all(|row| {
                        row.batch_end.as_ref().is_none_or(|end| {
                            end.step == row.step
                                && end.as_bytes().len() <= MAX_GUEST_ROW_POSITION_BYTES
                        })
                    })
                }
                None => false,
            },
        }
    }

    /// How many rows the page has, where the positions of its rows say it. A page of rows their
    /// branches name counts them by its branches.
    pub fn rows(&self) -> Option<usize> {
        match self {
            Self::OnePerBranch => None,
            Self::Sequences(rows) | Self::HeldRecords(rows) => Some(rows.len()),
            Self::Accumulators(rows) => Some(rows.len()),
            Self::HeldRows(rows) => Some(rows.len()),
            Self::SeenKeys(rows) => Some(rows.len()),
            Self::GuestRows(rows) => Some(rows.len()),
        }
    }

    /// What a read that examined its branch through the page's row `index` has examined of it, or
    /// nothing for a row the page does not have (or for an interior row of a WASM guest batch that
    /// is not a resumable batch boundary).
    pub fn through(&self, index: usize) -> Option<StateTableBranchRows> {
        let position = match self {
            Self::OnePerBranch => return Some(StateTableBranchRows::All),
            Self::Sequences(rows) => StateTableRowPosition::Sequence(*rows.get(index)?),
            Self::Accumulators(rows) => StateTableRowPosition::Accumulator(*rows.get(index)?),
            Self::HeldRecords(rows) => StateTableRowPosition::HeldRecord(*rows.get(index)?),
            Self::HeldRows(rows) => StateTableRowPosition::HeldRow(*rows.get(index)?),
            Self::SeenKeys(rows) => StateTableRowPosition::SeenKey(*rows.get(index)?),
            Self::GuestRows(rows) => {
                StateTableRowPosition::Guest(rows.get(index)?.batch_end.clone()?)
            }
        };
        Some(StateTableBranchRows::Through(position))
    }

    /// Whether the page's row at `index` starts strictly after `after` within the same branch.
    pub fn row_follows(&self, index: usize, after: &StateTableBranchRows) -> bool {
        match self {
            Self::GuestRows(rows) => {
                let Some(row) = rows.get(index) else {
                    return false;
                };
                match after {
                    StateTableBranchRows::All => false,
                    StateTableBranchRows::Through(StateTableRowPosition::Guest(earlier)) => {
                        row.step > earlier.step
                    }
                    StateTableBranchRows::Through(_) => false,
                }
            }
            _ => self.through(index).is_some_and(|first| first.exceed(after)),
        }
    }

    /// Whether a branch reach `end` has come at least as far as row `last_index` of that branch.
    pub fn reached_past_row(&self, last_index: usize, end: &StateTableBranchRows) -> bool {
        match self {
            Self::GuestRows(rows) => {
                let Some(last) = rows.get(last_index) else {
                    return false;
                };
                match end {
                    StateTableBranchRows::All => true,
                    StateTableBranchRows::Through(StateTableRowPosition::Guest(end_pos)) => {
                        if end_pos.step > last.step {
                            return true;
                        }
                        end_pos.step == last.step
                            && last.batch_end.as_ref().is_some_and(|b| b == end_pos)
                    }
                    StateTableBranchRows::Through(_) => false,
                }
            }
            _ => self
                .through(last_index)
                .is_some_and(|held| *end == held || end.exceed(&held)),
        }
    }

    /// Given `taken_count` rows taken starting at `first_row` of a branch, returns the largest
    /// resumable prefix `(keep_count, rows)` within `1..=taken_count`. For native tables this is
    /// always `(taken_count, through(first_row + taken_count - 1))`; for `GuestRows` it rolls back
    /// to the last completed guest batch boundary (`batch_end.is_some()`), or `None` if no batch
    /// boundary was reached yet.
    pub fn resumable_prefix(
        &self,
        first_row: usize,
        taken_count: usize,
    ) -> Option<(usize, StateTableBranchRows)> {
        if taken_count == 0 {
            return None;
        }
        match self {
            Self::GuestRows(rows) => {
                for keep in (1..=taken_count).rev() {
                    let index = first_row.checked_add(keep - 1)?;
                    if let Some(end) = rows.get(index)?.batch_end.clone() {
                        return Some((
                            keep,
                            StateTableBranchRows::Through(StateTableRowPosition::Guest(end)),
                        ));
                    }
                }
                None
            }
            _ => {
                let index = first_row.checked_add(taken_count - 1)?;
                Some((taken_count, self.through(index)?))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;
    use crate::ModelKind;

    #[test]
    fn lanes_are_read_by_partition_number() {
        let lanes = [
            StateTableLane::Unit(Unit::SINGLE),
            StateTableLane::Unit(Unit::partition(0)),
            StateTableLane::Unit(Unit::partition(2)),
            StateTableLane::Unit(Unit::partition(10)),
        ];
        assert!(lanes.is_sorted());
    }

    #[test]
    fn a_key_position_is_written_as_hexadecimal_text() {
        let position = BranchKeyPosition::new(vec![0, 0x61, 0xff]);
        let written = serde_json::to_string(&position).assured("bytes always write as text");
        assert_eq!(written, "\"0061ff\"");
        let read: BranchKeyPosition =
            serde_json::from_str(&written).assured("the written text reads back");
        assert_eq!(read, position);
        for malformed in ["\"006\"", "\"0g\"", "[0, 97]"] {
            assert!(
                serde_json::from_str::<BranchKeyPosition>(malformed).is_err(),
                "{malformed} names no position"
            );
        }
    }

    #[test]
    fn a_key_positions_debug_text_holds_none_of_the_keys_values() {
        let position = BranchKeyPosition::new(b"acme".to_vec());
        assert_eq!(format!("{position:?}"), "BranchKeyPosition(4 bytes)");
    }

    #[test]
    fn a_position_follows_those_a_read_comes_to_before_it() {
        let at = |branch: &[u8], rows| StateTableBranchPosition {
            branch: Some(BranchKeyPosition::new(branch.to_vec())),
            rows,
        };
        let through =
            |sequence| StateTableBranchRows::Through(StateTableRowPosition::Sequence(sequence));
        let positions = [
            at(b"acme", through(3)),
            at(b"acme", through(7)),
            at(b"acme", StateTableBranchRows::All),
            at(b"beta", through(1)),
            at(b"beta", StateTableBranchRows::All),
        ];
        for (index, position) in positions.iter().enumerate() {
            for (other, earlier) in positions.iter().enumerate() {
                assert_eq!(
                    position.follows(earlier),
                    index > other,
                    "{position:?} against {earlier:?}"
                );
            }
        }
    }

    #[test]
    fn remembered_keys_stand_by_their_time_and_then_by_their_digest() {
        let through = |seen_at, digest| {
            let position = SeenKeyPosition {
                seen_at: Timestamp::from_unix_nanos(seen_at),
                key: SeenKeyDigest::new([digest; SeenKeyDigest::BYTES]),
            };
            StateTableBranchRows::Through(StateTableRowPosition::SeenKey(position))
        };
        let positions = [
            through(-1, 200),
            through(0, 3),
            through(0, 9),
            through(5, 0),
            StateTableBranchRows::All,
        ];
        for (index, position) in positions.iter().enumerate() {
            for (other, earlier) in positions.iter().enumerate() {
                assert_eq!(
                    position.exceed(earlier),
                    index > other,
                    "{position:?} against {earlier:?}"
                );
            }
        }
    }

    #[test]
    fn positions_of_two_kinds_of_state_have_no_order() {
        let of = |row| StateTableBranchPosition {
            branch: None,
            rows: StateTableBranchRows::Through(row),
        };
        let sequence = of(StateTableRowPosition::Sequence(1));
        let record = of(StateTableRowPosition::HeldRecord(2));
        assert!(!sequence.follows(&record));
        assert!(!record.follows(&sequence));

        let parametrized = StateTableBranchPosition {
            branch: Some(BranchKeyPosition::new(b"acme".to_vec())),
            rows: StateTableBranchRows::All,
        };
        assert!(!parametrized.follows(&sequence));
        assert!(!sequence.follows(&parametrized));
    }

    #[test]
    fn a_page_names_what_was_examined_through_each_of_its_rows() {
        let sequences = StateTableRowPositions::Sequences(vec![4, 9]);
        assert_eq!(sequences.rows(), Some(2));
        assert_eq!(
            sequences.through(1),
            Some(StateTableBranchRows::Through(
                StateTableRowPosition::Sequence(9)
            ))
        );
        assert_eq!(sequences.through(2), None);

        let records = StateTableRowPositions::OnePerBranch;
        assert_eq!(records.rows(), None);
        assert_eq!(records.through(0), Some(StateTableBranchRows::All));
    }

    #[test]
    fn the_rows_of_every_table_have_one_kind_of_position() {
        let kinds = [
            StateTableRowPositions::OnePerBranch,
            StateTableRowPositions::Sequences(Vec::new()),
            StateTableRowPositions::Accumulators(Vec::new()),
            StateTableRowPositions::HeldRecords(Vec::new()),
            StateTableRowPositions::HeldRows(Vec::new()),
            StateTableRowPositions::SeenKeys(Vec::new()),
        ];
        let mut used = vec![false; kinds.len()];
        for kind in <ModelKind as strum::IntoEnumIterator>::iter() {
            for table in kind.state_tables() {
                let fitting = kinds.iter().map(|positions| positions.are_of(table));
                let fitting = fitting.collect::<Vec<_>>();
                let count = fitting.iter().filter(|fits| **fits).count();
                assert_eq!(count, 1, "the rows of {table:?} have one kind of position");
                for (used, fits) in used.iter_mut().zip(fitting) {
                    *used |= fits;
                }
            }
        }
        assert!(
            used.iter().all(|used| *used),
            "some table has each kind of position: {used:?}"
        );
    }

    #[test]
    fn the_rows_of_a_branch_stand_in_its_order() {
        let held = |route, arrival| HeldRowPosition { route, arrival };
        let seen = |seen_at, digest| SeenKeyPosition {
            seen_at: Timestamp::from_unix_nanos(seen_at),
            key: SeenKeyDigest::new([digest; SeenKeyDigest::BYTES]),
        };
        // The first two rows are of one branch, the third is the first of another.
        for ascending in [
            StateTableRowPositions::Sequences(vec![4, 9, 1]),
            StateTableRowPositions::Accumulators(vec![0, 1, 0]),
            StateTableRowPositions::HeldRecords(vec![4, 9, 1]),
            StateTableRowPositions::HeldRows(vec![held(1, 9), held(2, 1), held(0, 1)]),
            StateTableRowPositions::SeenKeys(vec![seen(1, 9), seen(2, 1), seen(1, 1)]),
        ] {
            assert!(ascending.ascend(0..2), "{ascending:?}");
            assert!(ascending.ascend(2..3), "{ascending:?}");
            assert!(ascending.ascend(1..1), "{ascending:?}");
            assert!(!ascending.ascend(1..3), "{ascending:?}");
            assert!(!ascending.ascend(2..4), "{ascending:?} has three rows");
        }
        let twice = StateTableRowPositions::Sequences(vec![4, 4]);
        assert!(!twice.ascend(0..2), "a branch has each of its rows once");
        let records = StateTableRowPositions::OnePerBranch;
        assert!(records.ascend(7..8));
        assert!(!records.ascend(0..2), "a branch keeps one record");

        let pos1 = GuestRowPosition::new(1, b"opaque-1".to_vec()).expect("valid guest pos");
        assert_eq!(format!("{pos1:?}"), "GuestRowPosition(step=1, 8 bytes)");
        assert!(GuestRowPosition::new(1, vec![0; MAX_GUEST_ROW_POSITION_BYTES + 1]).is_none());
        let guest_rows = StateTableRowPositions::GuestRows(vec![
            GuestBatchRow {
                step: 1,
                row_in_batch: 0,
                batch_end: None,
            },
            GuestBatchRow {
                step: 1,
                row_in_batch: 1,
                batch_end: Some(pos1.clone()),
            },
            GuestBatchRow {
                step: 2,
                row_in_batch: 0,
                batch_end: None,
            },
        ]);
        assert!(guest_rows.ascend(0..3));
        assert_eq!(guest_rows.through(0), None);
        assert_eq!(
            guest_rows.through(1),
            Some(StateTableBranchRows::Through(StateTableRowPosition::Guest(
                pos1.clone()
            )))
        );
        assert_eq!(
            guest_rows.resumable_prefix(0, 3),
            Some((
                2,
                StateTableBranchRows::Through(StateTableRowPosition::Guest(pos1.clone()))
            ))
        );
        assert_eq!(guest_rows.resumable_prefix(0, 1), None);
        assert!(guest_rows.row_follows(
            2,
            &StateTableBranchRows::Through(StateTableRowPosition::Guest(pos1))
        ));
    }
}
