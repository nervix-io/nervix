//! Writes the requests that carry the emitter's statements.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** What each statement of the emitter is written from, the memory its request takes
//!   from the first node to the last byte, and the room kept for its answer.
//! - **Depends on.** The node's executor and memory, the statements, and the body of a request.
//! - **Must not know.** When a request is sent, what its answer means, or which rows belong
//!   together.
//!
//! A request and the room for its answer are reserved together, while nothing else of them is held.
//! So an answer that arrives never waits for memory, and a request waits for all of its memory at
//! once.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the requests of the Snowflake table emitter")
)]

use arch_into::ArchInto as _;
use bytes::Bytes;
use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_bounded_write::CountedBytes;
use nervix_execution::{
    AdmissionError, Attempt, Cancellation, ChargedBytes, CpuForm, CpuSemaphore, DataKind,
    ExecutionFailure, Executor, GrowingCharge, Reservation,
};
use nervix_primitives::sync::Arc;
use thiserror::Error;

use super::rows::{OwnedRows, RowCost};
use crate::{
    held_bytes::HeldBytes,
    sql_api::{AnswerRoom, StatementContext, StatementRequest},
    statement::{BoundStatement, InsertPlan, TableReference, autocommit_lookup, facts_lookup},
};

/// The most memory a lookup's statement takes, whatever names it holds.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds a fixed number of nodes and names of at most 255 characters"
    )
)]
const LOOKUP_BYTES: u64 = 48 * 1024;

/// Why a request was not written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(super) enum EncodeError {
    #[error("the node gave no memory for the request")]
    Memory,
    #[error("the node stopped before the request was written")]
    Stopped,
    /// The rows were not checked against the table the request is for. What the value lacks is
    /// beneath.
    #[error("the table does not take a value of the rows")]
    Value,
}

impl EncodeError {
    /// What an ended attempt at a job says about the request it was to write.
    pub(super) fn of_failure(failure: Report<ExecutionFailure>) -> Report<Self> {
        let error = match failure.current_context() {
            ExecutionFailure::Admission => Self::Memory,
            ExecutionFailure::Execution => Self::Stopped,
        };
        failure.change_context(error)
    }

    /// Whether the request needs more memory than the node ever gives one, so that waiting for it
    /// is of no use.
    pub(super) fn is_too_large(error: &Report<Self>) -> bool {
        matches!(
            error.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::ExceedsBudget { .. })
        )
    }
}

/// What a statement is written from, as the job that writes it holds it.
#[derive(Debug)]
pub(super) enum StatementSource {
    /// The question whether a statement commits what it wrote.
    Autocommit,
    /// The lookup of a table's facts.
    Facts(TableReference),
    /// The description of a table.
    Description(TableReference),
    /// The insert of `rows`, all of them.
    Insert {
        rows: OwnedRows,
        plan: Arc<InsertPlan>,
    },
}

impl StatementSource {
    /// The memory the statement is known to take before its rows are read.
    fn least_charge(&self) -> u64 {
        match self {
            Self::Autocommit | Self::Facts(_) | Self::Description(_) => LOOKUP_BYTES,
            Self::Insert { rows, plan } => {
                let mut least = HeldBytes::default();
                least.include(plan.frame_bytes());
                least.include(rows.held_bytes(plan));
                least.total()
            }
        }
    }

    /// Builds the statement once `charge` covers it.
    fn build(
        &self,
        charge: &mut GrowingCharge,
        cancellation: &Cancellation,
    ) -> error_stack::Result<BoundStatement<'_>, EncodeError> {
        charge
            .grow_by(self.least_charge())
            .change_context(EncodeError::Memory)?;
        let (rows, plan) = match self {
            Self::Autocommit => return Ok(autocommit_lookup()),
            Self::Facts(table) => return Ok(facts_lookup(table)),
            Self::Description(table) => return Ok(table.description()),
            Self::Insert { rows, plan } => (rows, plan),
        };
        let typed = rows.beside(plan);
        let mut cost = RowCost::NONE;
        for row in 0..rows.len() {
            let row = match typed.cost(row) {
                Ok(row) => row,
                Err(refused) => {
                    return Err(
                        Report::new(refused.value.refusal).change_context(EncodeError::Value)
                    );
                }
            };
            cost = cost.and(row);
        }
        charge
            .grow_by(cost.memory)
            .change_context(EncodeError::Memory)?;
        typed.insert(0..rows.len(), cancellation)
    }
}

/// A request that is ready to be sent.
pub(super) struct EncodedRequest {
    /// The body, which holds its own memory until its last byte is sent.
    pub(super) body: Bytes,
    /// The bytes of the body.
    pub(super) size: u64,
    /// The memory the answers are read in.
    pub(super) room: AnswerRoom,
}

/// Writes the request that runs the statement of `source` with `context`, and keeps `answer_room`
/// bytes for its answers. It waits for memory for as long as the node has none to give.
pub(super) async fn encode(
    executor: &Executor,
    source: StatementSource,
    context: &Arc<StatementContext>,
    answer_room: u64,
) -> error_stack::Result<EncodedRequest, EncodeError> {
    let context = Arc::clone(context);
    // The attempt that runs short says how much it lacks, so any first charge will do. This one
    // covers what is known beforehand, unless that is more than there is.
    let initial = match answer_room.checked_add(source.least_charge()) {
        Some(known) => known.min(executor.budget_capacity(DataKind::Emitting)),
        None => executor.budget_capacity(DataKind::Emitting),
    };
    let encoded = executor
        .run_growing(
            CpuForm::BySize(CpuSemaphore::DataPath),
            DataKind::Emitting,
            initial,
            source,
            move |source, charge, cancellation| {
                let encoded = write(&source, &context, answer_room, charge, cancellation);
                Attempt::of(encoded, source)
            },
        )
        .await;
    match encoded {
        Ok(encoded) => encoded,
        Err(failure) => Err(EncodeError::of_failure(failure)),
    }
}

fn write(
    source: &StatementSource,
    context: &StatementContext,
    answer_room: u64,
    charge: Reservation,
    cancellation: &Cancellation,
) -> error_stack::Result<EncodedRequest, EncodeError> {
    let mut charge = GrowingCharge::new(charge);
    charge
        .grow_by(answer_room)
        .change_context(EncodeError::Memory)?;
    let statement = source.build(&mut charge, cancellation)?;
    cancellation.check().change_context(EncodeError::Stopped)?;
    let size = body_size(&statement, context);
    charge.grow_by(size).change_context(EncodeError::Memory)?;
    cancellation.check().change_context(EncodeError::Stopped)?;
    let mut body = Vec::with_capacity(size.arch_into());
    request(&statement, context)
        .write_to(&mut body)
        .assured("a Vec takes every byte, and JSON has a form for every part of a request");
    drop(statement);
    let mut charge = charge.into_reservation();
    let room = charge
        .split_off(answer_room)
        .assured("the charge grew by the room for the answers above");
    let written = charge
        .split_off(size)
        .assured("the charge grew by the size of the body above");
    Ok(EncodedRequest {
        body: Bytes::from_owner(ChargedBytes::from_owned(body, written)),
        size,
        room: AnswerRoom::new(room),
    })
}

/// The exact bytes the body of a request has, counted by the encoder that writes it.
pub(super) fn body_size(statement: &BoundStatement<'_>, context: &StatementContext) -> u64 {
    let mut counted = CountedBytes::default();
    request(statement, context)
        .write_to(&mut counted)
        .assured("no request has 2^64 bytes, and JSON has a form for every part of one");
    counted.count()
}

fn request<'a>(
    statement: &'a BoundStatement<'a>,
    context: &'a StatementContext,
) -> StatementRequest<'a> {
    StatementRequest {
        statement: statement.tree(),
        context,
        bindings: statement.bindings(),
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "encode_tests.rs"]
mod tests;
