//! One page of a state table, read from the unit that keeps it in the order of its branches.
//!
//! Layer: data plane.
//! - **Owns.** The contract of an owner's page read, which kind of state answers it, and the
//!   records a materialized relay answers with.
//! - **Depends on.** Its driver, page and branch modules, the state each kind publishes or holds,
//!   and bounded execution admission.
//! - **Must not know.** Statements, continuations, what other units of the table answer, sessions,
//!   or how a page travels.
//!
//! A page walks the branches of one unit in key order from the place an earlier page ended at. It
//! looks each branch's state up when its turn comes, so it reads every branch as it is then, and
//! it holds nothing between two pages. Each kind of state says how its rows are found, in which
//! order they stand and where each of them stands; the driver does the rest once for all kinds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "operators read state tables on explicit request, outside all data work"
    )
)]

mod driver;
mod keys;
mod materialized;
mod page;
mod progress;
mod restored;
pub(in crate::runtime) mod wasm;

#[cfg(test)]
mod cost_tests;
#[cfg(test)]
pub(in crate::runtime) mod fixtures;
#[cfg(test)]
mod tests;

use arrow_schema::Schema;
use error_stack::Report;
use nervix_execution::Executor;
use nervix_interconnect::StateTableCopies;
use nervix_models::{
    BranchKeyPosition, DomainName, ModelKind, ProcessorStateSection, ScheduledUnit,
    SchemaFingerprint, StatePartitioning, StateTableBranchPosition, StateTableRef, Unit,
};
use nervix_primitives::{sync::StdArc, time::Instant};

pub(super) use self::{
    driver::{
        AccumulatorIndex, HeldRecordNumber, OnlyRow, Opened, RowStep, StateTableSource, StepLimits,
        WindowSequence, read_page,
    },
    keys::{PageKey, TableBranches},
    page::{Charging, PageColumns, ReplyMemory, RowCharge, StateTablePageMemory},
    restored::RestoredUnit,
};
pub(crate) use self::{
    keys::StateTableSeek,
    page::{
        RemoteStateTableReply, StateTablePage, StateTablePageBounds, StateTableReply, StateTableRun,
    },
    progress::ReadProgress,
};
use super::{
    Runtime,
    processor_state_inspection::{ProcessorStatePageError, ProcessorStateTableFilter},
};

pub(super) type ReadResult<T> = error_stack::Result<T, ProcessorStatePageError>;

/// What one page of a state table is asked of the unit that keeps it.
pub(crate) struct StateTableRead<'a> {
    pub(crate) domain: &'a DomainName,
    pub(crate) table: &'a StateTableRef,
    pub(crate) unit: Unit,
    /// How the committed state places the unit on this node.
    pub(crate) placed: &'a ScheduledUnit,
    /// The identity of the state that the condition, the seek and the layout were planned for.
    pub(crate) schema: SchemaFingerprint,
    /// The columns of the table's rows: those of the state, then those of the key that the rows of
    /// some tables carry beside it.
    pub(crate) layout: StdArc<Schema>,
    /// How the state was divided when the unit was chosen.
    pub(crate) partitioning: StatePartitioning,
    pub(crate) copies: StateTableCopies,
    /// Whether the page names every branch it finds, also those none of whose rows it holds.
    pub(crate) names_every_branch: bool,
    pub(crate) seek: StateTableSeek,
    /// Where the page continues, or nothing to begin with the first branch.
    pub(crate) after: Option<StateTableBranchPosition>,
    /// The last branch the page may read.
    pub(crate) until: Option<BranchKeyPosition>,
    pub(crate) condition: Option<ProcessorStateTableFilter>,
    pub(crate) bounds: StateTablePageBounds,
    /// The instant the page stops examining rows, once it has something to answer with.
    pub(crate) deadline: Instant,
}

/// The unit a page is read from, and the committed state it was chosen under.
#[derive(Clone, Copy)]
pub(crate) struct ReadUnit<'a> {
    pub(crate) domain: &'a DomainName,
    pub(crate) table: &'a StateTableRef,
    pub(crate) unit: Unit,
    pub(crate) schema: SchemaFingerprint,
    pub(crate) partitioning: StatePartitioning,
    pub(crate) copies: StateTableCopies,
}

impl StateTableRead<'_> {
    fn read_unit(&self) -> ReadUnit<'_> {
        ReadUnit {
            domain: self.domain,
            table: self.table,
            unit: self.unit,
            schema: self.schema,
            partitioning: self.partitioning,
            copies: self.copies,
        }
    }
}

impl Runtime {
    /// Reads one page of a state table from a unit this node keeps.
    ///
    /// The caller runs the read within allowances of the memory classes it takes
    /// ([`Executor::within_allowance`]). A page takes what it needs for its first row or branch as
    /// a charge it requires, which runs the read again within a larger share when it does not fit.
    /// After that it takes only what the share has room for, and ends where the room does.
    ///
    /// Nothing here ends a page that has examined nothing. Whoever asked for it follows `progress`,
    /// and gives the page up once it has waited for others too long ([`ReadProgress::answer_of`]).
    pub(crate) async fn read_state_table_page(
        &self,
        executor: &Executor,
        read: &StateTableRead<'_>,
        progress: &ReadProgress,
    ) -> ReadResult<StateTablePage> {
        let branches = self.table_branches(read.read_unit(), read.placed)?;
        match read.table {
            StateTableRef::Relay(relay) => {
                self.read_relay_records(executor, read, relay, &branches, progress)
                    .await
            }
            StateTableRef::Processor { processor, section } => match (processor.kind, section) {
                (
                    ModelKind::Deduplicator | ModelKind::WindowProcessor,
                    ProcessorStateSection::Keys
                    | ProcessorStateSection::Rows
                    | ProcessorStateSection::Header
                    | ProcessorStateSection::Accumulators,
                ) => {
                    self.read_published_table(
                        executor, read, processor, *section, &branches, progress,
                    )
                    .await
                }
                (
                    ModelKind::Inferencer,
                    ProcessorStateSection::Header | ProcessorStateSection::State,
                ) => {
                    self.read_inferencer_table(
                        executor, read, processor, *section, &branches, progress,
                    )
                    .await
                }
                (
                    ModelKind::Reorderer | ModelKind::Correlator,
                    ProcessorStateSection::Pending
                    | ProcessorStateSection::Left
                    | ProcessorStateSection::Right,
                ) => {
                    self.read_held_table(executor, read, processor, *section, &branches, progress)
                        .await
                }
                (ModelKind::WasmProcessor, ProcessorStateSection::Header) => {
                    self.read_wasm_header_table(executor, read, processor, &branches, progress)
                        .await
                }
                _ => Err(Report::new(ProcessorStatePageError::NoSuchTable)),
            },
            StateTableRef::WasmTable { processor, table } => {
                self.read_wasm_guest_table(executor, read, processor, table, &branches, progress)
                    .await
            }
        }
    }
}
