//! How much memory an insert takes while it is built and its text is written.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The most bytes each part of an insert takes, so that all of them can be charged
//!   before the first one is allocated.
//! - **Depends on.** The sizes of a statement's nodes and of its bound values, and the types of the
//!   columns it fills.
//! - **Must not know.** Arrow, which rows an insert has, or where its memory comes from.
//!
//! The figures are upper bounds. A unit test builds inserts of every shape and holds everything they
//! allocate to them, so a change of the library or of the statement cannot pass them unnoticed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the memory figures of a Snowflake insert")
)]

use std::mem::size_of;

use arch_into::ArchInto as _;
use sqlparser::ast::{Expr, Parens};

use super::{ColumnType, InsertPlan};
use crate::{
    held_bytes::{GROWTH, HeldBytes},
    sql_api::Binding,
};

/// What every insert has: its table, its context and the part of its guard that is about the table.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds a fixed number of nodes and names of at most 255 characters"
    )
)]
const STATEMENT: usize = 80 * 1024;
/// What an insert has for each column: its name, its projection and its facts in the guard.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "bounds a fixed number of nodes for each column")
)]
const COLUMN: usize = 8 * 1024;
/// What an insert has for each list column beside its levels: the elements it reads, and the join
/// that brings the lists back to their rows.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "bounds a fixed number of nodes for each list column")
)]
const LIST: usize = 28 * 1024;
/// What an insert has for each level of a list column: one more step.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "bounds a fixed number of nodes for each level")
)]
const LEVEL: usize = 14 * 1024;
/// What a step has for each position it passes on.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "bounds a fixed number of nodes for each position")
)]
const POSITION: usize = 4 * 1024;
/// How often the name of a column stands in an insert.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "a name stands among the columns and in the guard")
)]
const NAMES: usize = 4;
/// What the text of a placeholder or of a number takes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "holds the digits of any 64-bit number, in the size an allocator rounds them to"
    )
)]
const SHORT_TEXT: usize = 32;
/// The statement, its text, the words the text is read as, and the statement they make.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "counts what reading a statement back holds at once")
)]
const READ_BACK_COPIES: usize = 5;

/// A cell of a row, with the text of the placeholder or number in it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "follows from the type sqlparser has for an expression"
    )
)]
const CELL: usize = size_of::<Expr>() + SHORT_TEXT;
/// A row of cells, beside the cells.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "follows from the type sqlparser has for a row of VALUES"
    )
)]
const ROW: usize = size_of::<Parens<Vec<Expr>>>();
/// A bound value, once in the rows it belongs to and once in the whole statement, both of which
/// grow as they are filled.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a bound value stands in two lists that grow by doubling"
    )
)]
const VALUE: usize = 2 * GROWTH * size_of::<Binding<'static>>();

impl InsertPlan {
    /// The most bytes an insert takes beside its rows and the elements of their lists. The row that
    /// stands for the elements of a list no row has is among them.
    pub(crate) fn frame_bytes(&self) -> u64 {
        let mut total = HeldBytes::default();
        total.add(1, STATEMENT);
        for column in self.columns() {
            total.add(1, COLUMN);
            total.add(NAMES, column.name.len());
            if let ColumnType::Array { .. } = column.column_type {
                total.add(1, LIST);
            }
            let (_, levels) = column.column_type.innermost();
            for level in 1..=levels {
                total.add(1, LEVEL);
                // The step of a level passes on the positions of every level above it.
                total.add(level, POSITION);
            }
        }
        total.total()
    }

    /// The most bytes a row takes in an insert, beside the elements of its lists and what its
    /// values hold themselves.
    pub(crate) fn row_bytes(&self) -> u64 {
        let mut total = HeldBytes::default();
        total.add(1, ROW);
        for column in self.columns() {
            total.add(1, CELL);
            total.add(1, VALUE);
            if let ColumnType::Array { .. } = column.column_type {
                // The insert keeps room for one element of each row from the start.
                total.add(1, ROW);
            }
        }
        total.total()
    }

    /// The most bytes an element that lies below `levels` lists takes in an insert, beside what it
    /// holds itself.
    pub(crate) fn element_bytes(levels: usize) -> u64 {
        let mut total = HeldBytes::default();
        // Its row, its positions and its value.
        total.add(1, CELL);
        total.add(levels, CELL);
        total.add(1, CELL);
        total.add(GROWTH, ROW);
        total.add(1, VALUE);
        total.total()
    }

    /// The most bytes [`Self::check_text`] takes.
    pub(crate) fn text_check_bytes(&self) -> u64 {
        let mut statement = HeldBytes::default();
        statement.include(self.frame_bytes());
        statement.include(self.row_bytes());
        for column in self.columns() {
            if let ColumnType::Array { .. } = column.column_type {
                let (_, levels) = column.column_type.innermost();
                statement.include(Self::element_bytes(levels));
            }
        }
        let mut total = HeldBytes::default();
        total.add(READ_BACK_COPIES, statement.total().arch_into());
        total.total()
    }
}

#[cfg(test)]
#[path = "memory_tests.rs"]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
