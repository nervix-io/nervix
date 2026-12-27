//! What a count of the state one unit keeps adds up.
//!
//! Layer: data plane.
//! - **Owns.** Adding up the branches, the rows, the bytes and the memory of one unit's state.
//! - **Depends on.** The shared measure of the memory behind graph state.
//! - **Must not know.** Which kind of state is counted, how it is found, who asks for the count, or
//!   how the count travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::StateInspectionCounts;

use super::{BranchKey, state_memory::StateMemoryMeasure};

/// What was counted so far of the state one unit keeps.
#[derive(Default)]
pub(super) struct StateCount {
    counts: StateInspectionCounts,
    /// The memory behind the state.
    pub(super) memory: StateMemoryMeasure,
}

impl StateCount {
    /// Adds the branch of `key`. State that belongs to no branch adds none.
    pub(super) fn add_branch(&mut self, key: &Option<BranchKey>) {
        self.counts.branches = added(self.counts.branches, u64::from(key.is_some()));
    }

    /// Adds `rows` rows that take `bytes` together.
    pub(super) fn add_rows(&mut self, rows: usize, bytes: u64) {
        let rows = u64::try_from(rows).assured("an addressable row count fits u64");
        self.counts.rows = added(self.counts.rows, rows);
        self.counts.bytes = added(self.counts.bytes, bytes);
    }

    /// The complete count.
    pub(super) fn finish(self) -> StateInspectionCounts {
        StateInspectionCounts {
            resident_memory: Some(self.memory.report()),
            ..self.counts
        }
    }
}

fn added(first: u64, second: u64) -> u64 {
    first
        .checked_add(second)
        .assured("what a node keeps in memory amounts to fewer than 2^64 rows and bytes")
}
