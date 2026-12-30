//! The rows of a write, beside the table columns their values go to.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Mapped rows as a job holds them, the check that a table takes every value of a row,
//!   what a row adds to its insert, and the insert of several rows.
//! - **Depends on.** Arrow batches, the values of a mapped column, and the insert statement.
//! - **Must not know.** How many rows one write has, how its request is sent, or how a refused row
//!   is reported.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the rows of a Snowflake write")
)]

use std::mem::size_of;

use arch_into::ArchInto as _;
use arrow_array::{ArrayRef, RecordBatch};
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_connector::{MappedEmitterMember, MappedEmitterRows};
use nervix_connector_snowflake_writes::RowNeeds;
use nervix_execution::{COOPERATIVE_UNIT_ITEMS, Cancellation};

use super::{
    encode::EncodeError,
    values::{ColumnValues, RefusedValue, ValueRefusal},
};
use crate::{
    held_bytes::HeldBytes,
    sql_api::Binding,
    statement::{BoundStatement, InsertPlan, RowInsert},
};

/// The bytes of `?`, which stands for a bound value in the text of a statement.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "the SQL API puts one question mark for a bound value")
)]
const PLACEHOLDER_BYTES: u64 = 1;
/// The bytes of `NULL`, which stands for a value that is missing.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "the SQL keyword NULL has four letters")
)]
const NULL_BYTES: u64 = 4;
/// Why the sum of what rows add to an insert cannot pass what 64 bits count.
const COUNTED: &str = "the rows are held in memory, and each byte of them adds a few KiB at most";

/// Mapped rows that a job takes with it. The columns are shared with the batches they came in.
#[derive(Debug, Clone)]
pub(super) struct OwnedRows {
    batches: Vec<RecordBatch>,
    members: Vec<MappedEmitterMember>,
}

impl OwnedRows {
    pub(super) fn of(rows: &MappedEmitterRows<'_>) -> Self {
        let mut batches = Vec::with_capacity(rows.carriers.len());
        for carrier in &rows.carriers {
            batches.push(carrier.batch.clone());
        }
        Self {
            batches,
            members: rows.members(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.members.len()
    }

    /// The most bytes the rows take beside the values they share, once they stand beside the
    /// columns of `plan`.
    pub(super) fn held_bytes(&self, plan: &InsertPlan) -> u64 {
        let mut batch = HeldBytes::default();
        batch.add(1, size_of::<RecordBatch>());
        batch.add(1, size_of::<Vec<ColumnValues<'_>>>());
        for column in plan.columns() {
            batch.add(1, size_of::<ArrayRef>());
            batch.include(ColumnValues::pair_bytes(&column.column_type));
        }
        let mut held = HeldBytes::default();
        held.add(self.batches.len(), batch.total().arch_into());
        held.add(self.members.len(), size_of::<MappedEmitterMember>());
        held.total()
    }

    /// The rows beside the columns `plan` fills with them.
    pub(super) fn beside<'a>(&'a self, plan: &'a InsertPlan) -> TypedRows<'a> {
        let mut batches = Vec::with_capacity(self.batches.len());
        for batch in &self.batches {
            let mut columns = Vec::with_capacity(plan.columns().len());
            for (values, column) in batch.columns().iter().zip(plan.columns()) {
                let values = ColumnValues::pair(values.as_ref(), &column.column_type)
                    .assured("the table was checked against the types every mapped batch has");
                columns.push(values);
            }
            batches.push(columns);
        }
        TypedRows {
            plan,
            row_bytes: plan.row_bytes(),
            batches,
            members: &self.members,
        }
    }
}

/// A value of a row that its column does not take.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RefusedCell {
    /// The number of the column among those the plan fills, counted from 0.
    pub(super) column: usize,
    pub(super) value: RefusedValue,
}

/// What a row adds to the insert that writes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RowCost {
    /// The bytes by which it makes the request longer, or fewer.
    pub(super) body: u64,
    /// The bytes it takes in memory while the insert is built, or more.
    pub(super) memory: u64,
    /// The rows it adds to one `VALUES` at most: itself, or the elements of its longest list.
    pub(super) constants: u64,
}

impl RowCost {
    /// What an insert without any row takes on its own.
    pub(super) const NONE: Self = Self {
        body: 0,
        memory: 0,
        constants: 0,
    };

    /// What this row and `other` add together.
    pub(super) fn and(self, other: Self) -> Self {
        Self {
            body: self.body.checked_add(other.body).assured(COUNTED),
            memory: self.memory.checked_add(other.memory).assured(COUNTED),
            constants: self.constants.checked_add(other.constants).assured(COUNTED),
        }
    }

    /// What the row needs of the things one statement has only so much of.
    pub(super) fn needs(self) -> RowNeeds {
        RowNeeds {
            memory: self.memory,
            constants: self.constants,
        }
    }

    /// Adds a cell that holds `value`, or nothing, and takes `memory` itself.
    fn add_cell(&mut self, value: Option<&Binding<'_>>, memory: u64) {
        let mut cell = Self {
            body: NULL_BYTES,
            memory,
            constants: 0,
        };
        if let Some(value) = value {
            let least = value.least_bytes();
            cell.body = least.checked_add(PLACEHOLDER_BYTES).assured(COUNTED);
            cell.memory = memory.checked_add(value.held_bytes()).assured(COUNTED);
        }
        *self = self.and(cell);
    }
}

/// Mapped rows whose columns are paired with the columns of their table.
pub(super) struct TypedRows<'a> {
    plan: &'a InsertPlan,
    /// What every row takes in memory beside its list elements.
    row_bytes: u64,
    /// The columns of each batch, in the order of the plan.
    batches: Vec<Vec<ColumnValues<'a>>>,
    members: &'a [MappedEmitterMember],
}

impl<'a> TypedRows<'a> {
    /// What the row with the number `row` adds to an insert, once the table is found to take all of
    /// its values.
    pub(super) fn cost(&self, row: usize) -> Result<RowCost, RefusedCell> {
        let member = self.members[row];
        let mut cost = RowCost {
            body: 0,
            memory: self.row_bytes,
            constants: 1,
        };
        let columns = self.batches[member.carrier].iter().zip(self.plan.columns());
        for (number, (values, column)) in columns.enumerate() {
            let refused = |value: RefusedValue| RefusedCell {
                column: number,
                value,
            };
            let is_missing = match values {
                ColumnValues::Scalar(values) => {
                    let value = match values.value(member.row) {
                        Ok(value) => value,
                        Err(refusal) => return Err(refused(refusal.into())),
                    };
                    cost.add_cell(value.as_ref(), 0);
                    value.is_none()
                }
                ColumnValues::List(lists) if lists.is_missing(member.row) => true,
                ColumnValues::List(lists) => {
                    let element_bytes = InsertPlan::element_bytes(lists.depth());
                    let mut elements = 0_u64;
                    let walked = lists.walk(member.row, &mut |_, element| {
                        cost.add_cell(element.as_ref(), element_bytes);
                        elements = elements.checked_add(1).assured(COUNTED);
                    });
                    if let Err(value) = walked {
                        return Err(refused(value));
                    }
                    cost.constants = cost.constants.max(elements);
                    false
                }
            };
            if is_missing && column.is_required {
                return Err(refused(ValueRefusal::Missing.into()));
            }
        }
        Ok(cost)
    }

    /// The insert that writes the rows with the numbers `rows`, in that order.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller numbers rows it holds, by a range or a list")
    )]
    pub(super) fn insert(
        &self,
        rows: impl ExactSizeIterator<Item = usize>,
        cancellation: &Cancellation,
    ) -> error_stack::Result<BoundStatement<'a>, EncodeError> {
        let mut insert = RowInsert::begin(self.plan, rows.len());
        let mut values = Vec::with_capacity(self.plan.columns().len());
        for (written, row) in rows.enumerate() {
            if written % COOPERATIVE_UNIT_ITEMS == 0 {
                cancellation.check().change_context(EncodeError::Stopped)?;
            }
            let member = self.members[row];
            let columns = &self.batches[member.carrier];
            for column in columns {
                if let ColumnValues::Scalar(column) = column {
                    let value = column
                        .value(member.row)
                        .change_context(EncodeError::Value)?;
                    values.push(value);
                }
            }
            let number = insert.push_row(values.drain(..));
            let mut list = 0..;
            for column in columns {
                let ColumnValues::List(lists) = column else {
                    continue;
                };
                let list = list
                    .next()
                    .assured("a table has far fewer columns than a usize counts");
                if lists.is_missing(member.row) {
                    continue;
                }
                let walked = lists.walk(member.row, &mut |positions, element| {
                    insert.push_element(list, number, positions, element);
                });
                if let Err(refused) = walked {
                    return Err(Report::new(refused.refusal).change_context(EncodeError::Value));
                }
            }
        }
        Ok(insert.finish())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "rows_tests.rs"]
mod tests;
