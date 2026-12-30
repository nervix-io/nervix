//! The rows that are written with one statement.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Cutting rows, in the order they come in, into runs that one statement each can carry,
//!   and telling a row that no statement can carry.
//! - **Depends on.** Nothing.
//! - **Must not know.** What a row holds, how it is measured, or whether the size of a request
//!   allows a whole run.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the cutting of rows into runs")
)]

use std::ops::Range;

use meticulous::OptionExt as _;

/// The most rows of constants Snowflake takes in one `VALUES`, as its reference of `VALUES` states.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Snowflake documents that VALUES takes at most 200,000 rows"
    )
)]
pub const MAX_CONSTANTS: u64 = 200_000;

/// What a row needs of the two things a statement has only so much of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowNeeds {
    /// The bytes it takes in memory while the statement is built, or more.
    pub memory: u64,
    /// The rows it adds to one `VALUES` at most: itself, or the elements of its longest list.
    pub constants: u64,
}

impl RowNeeds {
    /// What a statement without any row needs for its rows.
    const NONE: Self = Self {
        memory: 0,
        constants: 0,
    };

    /// What these needs and those of `other` are together, where 64 bits count them.
    fn and(self, other: Self) -> Option<Self> {
        Some(Self {
            memory: self.memory.checked_add(other.memory)?,
            constants: self.constants.checked_add(other.constants)?,
        })
    }
}

/// Where a row was placed.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placed {
    /// In the last run.
    InRun,
    /// In no run, because it alone has more constants than one `VALUES` takes.
    TooManyConstants,
    /// In no run, because it alone needs more memory than the rows of one statement may take.
    TooMuchMemory,
}

/// Rows cut into runs, each of which one statement can carry.
#[derive(Debug)]
pub struct Runs {
    /// The most memory the rows of one statement may take, in bytes.
    room: u64,
    /// What the rows of the last run need together.
    needs: RowNeeds,
    /// The place of the first row of the last run among the rows that are in runs.
    start: usize,
    /// How many rows are in runs.
    rows: usize,
    /// The runs before the last one.
    ended: Vec<Range<usize>>,
}

impl Runs {
    /// No rows yet. Those of one run will need at most `room` bytes of memory.
    pub fn within(room: u64) -> Self {
        Self {
            room,
            needs: RowNeeds::NONE,
            start: 0,
            rows: 0,
            ended: Vec::new(),
        }
    }

    /// Adds the next row to the last run, or begins another run with it where the last one cannot
    /// take it. A row that no statement can carry stays out of the runs.
    pub fn add(&mut self, row: RowNeeds) -> Placed {
        if row.constants > MAX_CONSTANTS {
            return Placed::TooManyConstants;
        }
        if row.memory > self.room {
            return Placed::TooMuchMemory;
        }
        self.needs = match self.needs.and(row) {
            Some(both) if both.constants <= MAX_CONSTANTS && both.memory <= self.room => both,
            _ => {
                self.end_run();
                row
            }
        };
        self.rows = self
            .rows
            .checked_add(1)
            .assured("the caller holds every row it adds in memory");
        Placed::InRun
    }

    /// The runs, each as the places of its rows among the rows that are in runs. They follow each
    /// other without a gap, and every one of them has a row.
    pub fn finish(mut self) -> Vec<Range<usize>> {
        self.end_run();
        self.ended
    }

    fn end_run(&mut self) {
        if self.start < self.rows {
            self.ended.push(self.start..self.rows);
        }
        self.start = self.rows;
    }
}

#[cfg(kani)]
mod kani_proofs;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::{MAX_CONSTANTS, Placed, RowNeeds, Runs};

    fn needs(memory: u64, constants: u64) -> RowNeeds {
        RowNeeds { memory, constants }
    }

    #[test]
    fn a_run_ends_before_the_row_that_would_pass_a_limit() {
        let mut runs = Runs::within(100);
        for row in [
            // These two fill the memory exactly.
            needs(60, 1),
            needs(40, 1),
            needs(1, 1),
            // These two fill one `VALUES` exactly.
            needs(1, 1),
            needs(1, MAX_CONSTANTS - 2),
            needs(1, 1),
        ] {
            assert_eq!(runs.add(row), Placed::InRun);
        }
        assert_eq!(runs.finish(), [0..2, 2..5, 5..6]);
    }

    #[test]
    fn a_row_no_statement_can_carry_is_in_no_run() {
        let mut runs = Runs::within(100);
        assert_eq!(runs.add(needs(50, 1)), Placed::InRun);
        assert_eq!(runs.add(needs(101, 1)), Placed::TooMuchMemory);
        assert_eq!(
            runs.add(needs(1, MAX_CONSTANTS + 1)),
            Placed::TooManyConstants
        );
        assert_eq!(runs.add(needs(50, 1)), Placed::InRun);
        let the_rows_around_them = 0..2;
        assert_eq!(runs.finish(), [the_rows_around_them]);
    }

    #[test]
    fn no_rows_make_no_run() {
        assert!(Runs::within(100).finish().is_empty());
        let mut refused = Runs::within(0);
        assert_eq!(refused.add(needs(1, 1)), Placed::TooMuchMemory);
        assert!(refused.finish().is_empty());
    }
}
