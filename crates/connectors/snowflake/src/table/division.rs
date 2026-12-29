//! Divides mapped rows into writes, each small enough for one request.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Which rows are written together, in the order they came in, and which rows no
//!   request can carry.
//! - **Depends on.** What each row adds to an insert, the contract's division by exact size, and
//!   the node's executor and memory.
//! - **Must not know.** The table's answers, how a refused row is reported, or whether a write has
//!   been made.
//!
//! Three limits decide: the statement's own `BATCH`, the constants Snowflake takes in one `VALUES`,
//! and the memory the node has for one request. The last two are kept from counts that never fall
//! short, so a write may be a little smaller than it could be. The exact size of a request decides
//! about `BATCH MAX SIZE` alone.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the division of rows into Snowflake writes")
)]

use std::{mem::size_of, ops::Range};

use arch_into::ArchInto as _;
use error_stack::ResultExt as _;
use meticulous::OptionExt as _;
use nervix_connector::{MeasuredRequest, RowOversize, RowRequest, RowRequestLimits};
use nervix_execution::{
    Attempt, COOPERATIVE_UNIT_ITEMS, Cancellation, CpuForm, CpuSemaphore, DataKind, Executor,
    GrowingCharge,
};
use nervix_primitives::sync::Arc;

use super::{
    encode::{EncodeError, body_size},
    rows::{OwnedRows, RefusedCell, RowCost, TypedRows},
};
use crate::{held_bytes::HeldBytes, sql_api::StatementContext, statement::InsertPlan};

/// The most rows of constants Snowflake takes in one `VALUES`, as its reference of `VALUES` states.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Snowflake documents that VALUES takes at most 200,000 rows"
    )
)]
pub(super) const CONSTANTS: u64 = 200_000;

/// The rows to divide, and what they are divided by.
#[derive(Debug, Clone)]
pub(super) struct Division {
    pub(super) rows: OwnedRows,
    pub(super) plan: Arc<InsertPlan>,
    pub(super) context: Arc<StatementContext>,
    pub(super) limits: RowRequestLimits,
    /// `BATCH MAX SIZE`, in bytes.
    pub(super) max_size: u64,
}

/// Rows divided into writes. Every row is in exactly one write or refused.
#[derive(Debug, Default)]
pub(super) struct DividedRows {
    /// The numbers of the rows of each write, in order.
    pub(super) writes: Vec<Vec<usize>>,
    /// The rows no write carries, in order.
    pub(super) refused: Vec<RefusedRow>,
    /// How often rows that belong together were divided because their request was too large.
    pub(super) subdivisions: u64,
}

impl DividedRows {
    /// Whether a row was refused for what the table takes, which can change.
    pub(super) fn refuses_values(&self) -> bool {
        for refused in &self.refused {
            if let RowRefusal::Value(_) = refused.refusal {
                return true;
            }
        }
        false
    }
}

/// A row that is not written.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct RefusedRow {
    pub(super) row: usize,
    pub(super) refusal: RowRefusal,
}

/// Why no request carries a row.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum RowRefusal {
    /// The table does not take one of its values.
    Value(RefusedCell),
    /// One of its lists has more elements than one `VALUES` has rows.
    Elements(u64),
    /// Its insert alone takes this many bytes of memory, more than the node ever has for one.
    Memory(u64),
    /// Its request alone is larger than `BATCH MAX SIZE`.
    Size(RowOversize),
}

/// A row that the table takes.
#[derive(Clone, Copy)]
struct AcceptedRow {
    row: usize,
    cost: RowCost,
}

/// The rows the table takes, in order.
struct AcceptedRows {
    rows: Vec<AcceptedRow>,
    /// The places of rows that fit one statement together, whatever the size of its request. Every
    /// row is in one of these runs.
    runs: Vec<Range<usize>>,
}

impl Division {
    /// Divides the rows. It waits for memory for as long as the node has none to give.
    pub(super) async fn run(
        self,
        executor: &Executor,
    ) -> error_stack::Result<DividedRows, EncodeError> {
        let capacity = executor.budget_capacity(DataKind::Emitting);
        // An attempt that needs more says so, and most find it beside this first charge.
        let initial = self.fixed_bytes().min(capacity);
        let divided = executor
            .run_growing(
                CpuForm::BySize(CpuSemaphore::DataPath),
                DataKind::Emitting,
                initial,
                self,
                move |division, charge, cancellation| {
                    let divided =
                        division.divide(capacity, &mut GrowingCharge::new(charge), cancellation);
                    Attempt::of(divided, division)
                },
            )
            .await;
        match divided {
            Ok(divided) => divided,
            Err(failure) => Err(EncodeError::of_failure(failure)),
        }
    }

    /// The most bytes a division takes beside the inserts it measures.
    fn held_bytes(&self) -> u64 {
        let rows = self.rows.len();
        let mut held = HeldBytes::default();
        held.include(self.rows.held_bytes(&self.plan));
        held.add(rows, size_of::<AcceptedRow>());
        held.grown::<Range<usize>>(rows);
        // The requests the rows were measured in, and the writes that are made of them.
        held.grown::<RowRequest<()>>(rows);
        held.grown::<Vec<usize>>(rows);
        held.add(rows, size_of::<usize>());
        // The refused rows, each with the positions that lead to its refused value.
        let mut positions = HeldBytes::default();
        positions.add(self.plan.deepest_list(), size_of::<usize>());
        held.grown::<RefusedRow>(rows);
        held.add(rows, positions.total().arch_into());
        held.total()
    }

    /// The bytes a division takes whatever its rows hold: its own, and those of an insert without
    /// any row.
    fn fixed_bytes(&self) -> u64 {
        let mut fixed = HeldBytes::default();
        fixed.include(self.held_bytes());
        fixed.include(self.plan.frame_bytes());
        fixed.total()
    }

    fn divide(
        &self,
        capacity: u64,
        charge: &mut GrowingCharge,
        cancellation: &Cancellation,
    ) -> error_stack::Result<DividedRows, EncodeError> {
        charge
            .grow_by(self.held_bytes())
            .change_context(EncodeError::Memory)?;
        let typed = self.rows.beside(&self.plan);
        let mut divided = DividedRows::default();
        // What is left for the rows of one insert once everything else has its memory. A node
        // without any left has no room for a single row.
        let room = match capacity.checked_sub(self.fixed_bytes()) {
            Some(room) => room,
            None => 0,
        };
        let accepted = self.accepted(&typed, room, cancellation, &mut divided.refused)?;
        for run in accepted.runs {
            let run = &accepted.rows[run];
            self.divide_run(run, &typed, charge, cancellation, &mut divided)?;
        }
        // The rows were refused in two passes, and the host reports them in this order.
        divided.refused.sort_unstable_by_key(|refused| refused.row);
        Ok(divided)
    }

    /// Finds the rows the table takes and cuts them into runs, none of which has more constants than
    /// one `VALUES` takes or needs more than `room` bytes for its rows. The other rows join
    /// `refused`.
    fn accepted(
        &self,
        typed: &TypedRows<'_>,
        room: u64,
        cancellation: &Cancellation,
        refused: &mut Vec<RefusedRow>,
    ) -> error_stack::Result<AcceptedRows, EncodeError> {
        let mut rows = Vec::with_capacity(self.rows.len());
        let mut runs = Vec::new();
        let mut start = 0;
        let mut total = RowCost::NONE;
        for row in 0..self.rows.len() {
            if row % COOPERATIVE_UNIT_ITEMS == 0 {
                cancellation.check().change_context(EncodeError::Stopped)?;
            }
            let refusal = match typed.cost(row) {
                Err(refused) => RowRefusal::Value(refused),
                Ok(cost) if cost.constants > CONSTANTS => RowRefusal::Elements(cost.constants),
                Ok(cost) if cost.memory > room => RowRefusal::Memory(cost.memory),
                Ok(cost) => {
                    total = total.and(cost);
                    if total.constants > CONSTANTS || total.memory > room {
                        // The row begins the next run.
                        runs.push(start..rows.len());
                        start = rows.len();
                        total = cost;
                    }
                    rows.push(AcceptedRow { row, cost });
                    continue;
                }
            };
            refused.push(RefusedRow { row, refusal });
        }
        runs.push(start..rows.len());
        Ok(AcceptedRows { rows, runs })
    }

    /// Divides the rows of `run` until every request is small enough, and adds the outcome to
    /// `divided`.
    fn divide_run(
        &self,
        run: &[AcceptedRow],
        typed: &TypedRows<'_>,
        charge: &mut GrowingCharge,
        cancellation: &Cancellation,
        divided: &mut DividedRows,
    ) -> error_stack::Result<(), EncodeError> {
        let requests = self.limits.try_divide(run.len(), |members| {
            self.measure(&run[members], typed, charge, cancellation)
        })?;
        divided.subdivisions = divided
            .subdivisions
            .checked_add(requests.subdivisions)
            .assured("fewer divisions are made than there are rows");
        for request in requests.requests {
            match request {
                RowRequest::Write { members, .. } => {
                    let mut write = Vec::with_capacity(members.len());
                    for accepted in &run[members] {
                        write.push(accepted.row);
                    }
                    divided.writes.push(write);
                }
                RowRequest::Oversize { member, oversize } => {
                    divided.refused.push(RefusedRow {
                        row: run[member].row,
                        refusal: RowRefusal::Size(oversize),
                    });
                }
            }
        }
        Ok(())
    }

    /// The size of the request that writes `rows`. Where the values of several rows alone are too
    /// large already, their size is enough to know that, and no insert is built.
    fn measure(
        &self,
        rows: &[AcceptedRow],
        typed: &TypedRows<'_>,
        charge: &mut GrowingCharge,
        cancellation: &Cancellation,
    ) -> error_stack::Result<MeasuredRequest<()>, EncodeError> {
        let mut cost = RowCost::NONE;
        for row in rows {
            cost = cost.and(row.cost);
        }
        if rows.len() > 1 && cost.body > self.max_size {
            return Ok(MeasuredRequest {
                size: cost.body,
                request: (),
            });
        }
        let mut memory = HeldBytes::default();
        memory.include(self.plan.frame_bytes());
        memory.include(cost.memory);
        let memory = memory.total();
        charge.grow_by(memory).change_context(EncodeError::Memory)?;
        let statement = typed.insert(rows.iter().map(|accepted| accepted.row), cancellation)?;
        let size = body_size(&statement, &self.context);
        drop(statement);
        charge.release(memory);
        Ok(MeasuredRequest { size, request: () })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "division_tests.rs"]
mod tests;
