//! Prove that rows are cut into runs exactly where a statement could not carry one more.
//!
//! The reference adds in 128 bits, where no sum of two 64-bit numbers overflows.

use std::ops::Range;

use super::{MAX_CONSTANTS, Placed, RowNeeds, Runs};

/// What rows need together.
#[derive(Clone, Copy)]
struct Sum {
    memory: u128,
    constants: u128,
}

impl Sum {
    const NONE: Self = Self {
        memory: 0,
        constants: 0,
    };

    fn with(self, row: RowNeeds) -> Self {
        Self {
            memory: self.memory + u128::from(row.memory),
            constants: self.constants + u128::from(row.constants),
        }
    }

    /// Whether one statement can carry the rows.
    fn fits(self, room: u64) -> bool {
        self.constants <= 200_000 && self.memory <= u128::from(room)
    }
}

fn any_needs() -> RowNeeds {
    RowNeeds {
        memory: kani::any(),
        constants: kani::any(),
    }
}

fn any_places() -> Range<usize> {
    kani::any()..kani::any()
}

/// Runs as any number of rows can leave them. The run at `earlier` stands for all that have ended,
/// because what comes later only adds to them.
fn any_runs(earlier: &Range<usize>) -> Runs {
    let mut ended = Vec::with_capacity(2);
    ended.push(earlier.clone());
    let runs = Runs {
        room: kani::any(),
        needs: any_needs(),
        start: kani::any(),
        rows: kani::any(),
        ended,
    };
    // The last run always fits one statement, and it needs nothing while it has no row.
    kani::assume(Sum::NONE.with(runs.needs).fits(runs.room));
    kani::assume(
        runs.start < runs.rows || (runs.start == runs.rows && runs.needs == RowNeeds::NONE),
    );
    runs
}

/// One row added to every state that earlier rows can leave.
#[kani::proof]
fn a_row_joins_the_last_run_exactly_while_one_statement_can_carry_both() {
    let earlier = any_places();
    let mut runs = any_runs(&earlier);
    let room = runs.room;
    let needs = runs.needs;
    let start = runs.start;
    let rows = runs.rows;
    let before = Sum::NONE.with(needs);
    // The caller holds every row it adds in memory, so there is always a next number.
    kani::assume(rows < usize::MAX);

    let row = any_needs();
    let alone = Sum::NONE.with(row).fits(room);
    let together = before.with(row).fits(room);
    let placed = runs.add(row);

    if alone {
        kani::assert(placed == Placed::InRun, "a row that fits alone is carried");
        kani::assert(runs.rows == rows + 1, "it is the next row");
        if together {
            kani::assert(runs.start == start, "it joins the last run");
            kani::assert(runs.ended.len() == 1, "no run ends");
            kani::assert(
                u128::from(runs.needs.memory) == before.with(row).memory
                    && u128::from(runs.needs.constants) == before.with(row).constants,
                "the last run needs what all of its rows need",
            );
        } else {
            kani::assert(runs.start == rows, "it begins a run");
            kani::assert(runs.needs == row, "its run needs what it needs");
            kani::assert(
                runs.ended.len() == 2 && runs.ended[1] == (start..rows),
                "the run before it ends with the row before it",
            );
        }
    } else {
        kani::assert(
            placed != Placed::InRun,
            "a row that does not fit alone is not carried",
        );
        kani::assert(
            (placed == Placed::TooManyConstants) == (row.constants > 200_000),
            "it is refused for the limit it passes",
        );
        kani::assert(
            runs.rows == rows && runs.start == start && runs.needs == needs,
            "the runs stay as they were",
        );
        kani::assert(runs.ended.len() == 1, "no run ends for it");
    }
    kani::assert(
        runs.ended[0] == earlier,
        "the runs before it stay as they were",
    );
    kani::assert(
        runs.room == room && Sum::NONE.with(runs.needs).fits(room),
        "one statement can carry the last run",
    );

    kani::cover!(
        needs.constants == MAX_CONSTANTS - 1 && row.constants == 1 && runs.start == start,
        "a run with exactly as many constants as VALUES takes"
    );
    kani::cover!(
        needs.constants == MAX_CONSTANTS && row.constants == 1 && runs.ended.len() == 2,
        "one constant more begins a run"
    );
    kani::cover!(
        needs.memory > 0 && runs.needs.memory == room && runs.start == start && start < rows,
        "a run that takes exactly the room there is"
    );
    kani::cover!(
        room == u64::MAX && needs.memory == u64::MAX && row.memory == 1 && runs.ended.len() == 2,
        "a sum that 64 bits cannot count begins a run"
    );
    kani::cover!(
        placed == Placed::TooMuchMemory && row.memory == room + 1,
        "a row of one byte too many"
    );
    kani::cover!(
        placed == Placed::TooManyConstants && row.constants == MAX_CONSTANTS + 1,
        "a row of one constant too many"
    );
}

/// The first state, and the end of the rows from every state that they can leave.
///
/// Together with the proof of one more row this covers any number of rows. The runs begin at the
/// first row, each of them begins where the one before it ends, and they end with the last row.
#[kani::proof]
fn the_last_run_is_kept_exactly_if_it_has_a_row() {
    let room: u64 = kani::any();
    let first = Runs::within(room);
    kani::assert(
        first.room == room && first.needs == RowNeeds::NONE,
        "all of the room is left for the first row",
    );
    kani::assert(
        first.start == 0 && first.rows == 0 && first.ended.is_empty(),
        "there is no run before the first row",
    );

    let earlier = any_places();
    let runs = any_runs(&earlier);
    let start = runs.start;
    let rows = runs.rows;
    let ended = runs.finish();
    kani::assert(ended[0] == earlier, "the runs before it stay as they were");
    if start < rows {
        kani::assert(
            ended.len() == 2 && ended[1] == (start..rows),
            "the last run is kept with all of its rows",
        );
    } else {
        kani::assert(ended.len() == 1, "no run is without a row");
    }

    kani::cover!(
        ended.len() == 2 && rows == start + 1,
        "the last run has one row"
    );
    kani::cover!(
        ended.len() == 2 && start == 0 && rows == usize::MAX,
        "one run has as many rows as can be counted"
    );
    kani::cover!(ended.len() == 1 && rows == 0, "there are no rows");
}
