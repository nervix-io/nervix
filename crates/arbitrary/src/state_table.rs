//! Positions of an ordered state table read: of lanes, of branch keys, and of rows of every kind,
//! and how the state they stand in is divided.

use nervix_models::{
    BranchKeyPosition, HeldRowPosition, PartitionEpochNumber, SeenKeyDigest, SeenKeyPosition,
    StatePartitioning, StateTableBranchPosition, StateTableBranchRows, StateTableLane,
    StateTablePosition, StateTableReach, StateTableRowPosition, StateTableRowPositions,
};

use crate::Arbitrary;

/// The most bytes a generated branch key's position has: more than a table keeps in one slot, so
/// both a key it holds whole and one it splits appear.
const KEY_POSITION_BYTES: usize = 48;

impl Arbitrary<'_> {
    /// How a state is divided among its units: not at all, or by any count in any epoch.
    pub fn state_partitioning(&mut self) -> StatePartitioning {
        if self.entropy().flag() {
            return StatePartitioning::Undivided;
        }
        StatePartitioning::Partitions {
            epoch: PartitionEpochNumber::new(self.positive_u64()),
            count: self.resolved_parametrizer_partitions(),
        }
    }

    /// Where a branch key stands in its order: any bytes, since a peer or a token may name a place
    /// at which no key stands.
    pub fn branch_key_position(&mut self) -> BranchKeyPosition {
        let count = self.entropy().count(KEY_POSITION_BYTES);
        let mut bytes = Vec::with_capacity(count);
        for _ in 0..count {
            bytes.push(self.entropy().byte());
        }
        BranchKeyPosition::new(bytes)
    }

    fn held_row_position(&mut self) -> HeldRowPosition {
        HeldRowPosition {
            route: u32::from(self.entropy().byte()),
            arrival: self.entropy().any_u64(),
        }
    }

    fn seen_key_position(&mut self) -> SeenKeyPosition {
        let seen_at = self.timestamp();
        let mut digest = [0; SeenKeyDigest::BYTES];
        for byte in &mut digest {
            *byte = self.entropy().byte();
        }
        SeenKeyPosition {
            seen_at,
            key: SeenKeyDigest::new(digest),
        }
    }

    /// The position of a row, of any kind of state that gives its rows one.
    pub fn state_table_row_position(&mut self) -> StateTableRowPosition {
        match self.entropy().byte() % 5 {
            0 => StateTableRowPosition::Sequence(self.entropy().any_u64()),
            1 => StateTableRowPosition::Accumulator(u32::from(self.entropy().byte())),
            2 => StateTableRowPosition::HeldRecord(self.entropy().any_u64()),
            3 => StateTableRowPosition::HeldRow(self.held_row_position()),
            _ => StateTableRowPosition::SeenKey(self.seen_key_position()),
        }
    }

    /// How far a read has come among the branches of one lane.
    pub fn state_table_branch_position(&mut self) -> StateTableBranchPosition {
        let branch = if self.entropy().flag() {
            Some(self.branch_key_position())
        } else {
            None
        };
        let rows = if self.entropy().flag() {
            StateTableBranchRows::Through(self.state_table_row_position())
        } else {
            StateTableBranchRows::All
        };
        StateTableBranchPosition { branch, rows }
    }

    /// Where a read of a state table continues.
    pub fn state_table_position(&mut self) -> StateTablePosition {
        let lane = if self.entropy().flag() {
            StateTableLane::Unit(self.unit())
        } else {
            StateTableLane::Merged
        };
        let reached = if self.entropy().flag() {
            StateTableReach::Branch(self.state_table_branch_position())
        } else {
            StateTableReach::End
        };
        StateTablePosition { lane, reached }
    }

    /// The positions of a page's `rows` rows, all of one kind of state.
    pub fn state_table_row_positions(&mut self, rows: usize) -> StateTableRowPositions {
        match self.entropy().byte() % 6 {
            0 => StateTableRowPositions::OnePerBranch,
            1 => StateTableRowPositions::Sequences(
                self.repeated(rows, |arbitrary| arbitrary.entropy().any_u64()),
            ),
            2 => StateTableRowPositions::Accumulators(
                self.repeated(rows, |arbitrary| u32::from(arbitrary.entropy().byte())),
            ),
            3 => StateTableRowPositions::HeldRecords(
                self.repeated(rows, |arbitrary| arbitrary.entropy().any_u64()),
            ),
            4 => StateTableRowPositions::HeldRows(self.repeated(rows, Self::held_row_position)),
            _ => StateTableRowPositions::SeenKeys(self.repeated(rows, Self::seen_key_position)),
        }
    }

    fn repeated<T>(&mut self, count: usize, mut draw: impl FnMut(&mut Self) -> T) -> Vec<T> {
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            values.push(draw(self));
        }
        values
    }
}
