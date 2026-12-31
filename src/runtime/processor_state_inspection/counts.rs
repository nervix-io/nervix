//! How much state a processor unit keeps, for its description.
//!
//! Layer: data plane.
//! - **Owns.** Counting what the branches of a reorderer or correlator unit hold, and finding the
//!   count of the kinds that publish their state.
//! - **Depends on.** The unit's own list of the branches it runs, what a branch task answers an
//!   inspection with, the counts of the kinds that publish their state, and the bounded executor.
//! - **Must not know.** Rows, columns, positions, which units a description asks, or how a count
//!   travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]

use nervix_execution::Cancelled;
use nervix_models::StateInspectionCounts;

use super::{super::state_count::StateCount, *};

type CountResult<T> = error_stack::Result<T, ProcessorStatePageError>;

impl Runtime {
    /// Counts the state `unit` of a reorderer, correlator, deduplicator or window processor keeps on
    /// this node: its branches, their rows and bytes, and the memory behind them.
    ///
    /// Counting copies no row, changes nothing and holds up no work of the unit. The caller runs it
    /// within allowances of the memory classes it takes ([`Executor::within_allowance`]), which may
    /// run it again.
    pub(crate) async fn count_processor_state(
        &self,
        executor: &Executor,
        domain: &DomainName,
        unit: &NodeUnitRef,
    ) -> CountResult<StateInspectionCounts> {
        let count = match unit.node.kind {
            ModelKind::Reorderer | ModelKind::Correlator => {
                self.count_held_state(executor, domain, unit).await?
            }
            ModelKind::Deduplicator | ModelKind::WindowProcessor => {
                self.count_published_state(executor, domain, unit).await?
            }
            _ => return Err(Report::new(ProcessorStatePageError::NoSuchTable)),
        };
        Ok(count.finish())
    }

    /// Counts what each branch of a reorderer or correlator unit held at the end of its last event,
    /// one branch after another, so that the count keeps the rows of one branch alive at a time.
    async fn count_held_state(
        &self,
        executor: &Executor,
        domain: &DomainName,
        unit: &NodeUnitRef,
    ) -> CountResult<StateCount> {
        let unit = self.held_unit(domain, unit)?;
        let mut count = StateCount::default();
        for branch in unit.running().await? {
            nervix_primitives::task::consume_budget().await;
            let key = branch.key.clone();
            let Some(held) = unit.rows_of(branch).await? else {
                continue;
            };
            let memory = executor
                .reserve_admission(MemoryClass::Commands)
                .await
                .change_context(ProcessorStatePageError::Admission)?;
            let form = CpuForm::for_items(held.entry_count(), CpuSemaphore::Control);
            count = executor
                .run(form, memory, move |_memory, cancellation| {
                    count.add_branch(&key);
                    count.add_held(&held, cancellation)?;
                    Ok::<_, Report<ProcessorStatePageError>>(count)
                })
                .await
                .change_context(ProcessorStatePageError::Admission)??;
        }
        Ok(count)
    }
}

impl StateCount {
    /// Adds everything one branch of a reorderer or correlator holds.
    fn add_held(&mut self, held: &HeldRowsView, cancellation: &Cancellation) -> CountResult<()> {
        if matches!(held, HeldRowsView::Unsupported) {
            return Err(Report::new(BranchStateReadError::Unsupported)
                .change_context(ProcessorStatePageError::Branch));
        }
        held.measure_storage(&mut self.memory);
        let mut allocations = HeldAllocations::default();
        let mut walked: Result<(), Cancelled> = Ok(());
        held.visit(|entry| {
            if walked.is_err() {
                return;
            }
            walked = cancellation.check();
            let first = allocations.include(entry, &mut self.memory);
            let (rows, bytes) = match entry {
                HeldRows::Batch(held) => {
                    (held.batch.batch().num_rows(), held.batch.estimated_bytes())
                }
                // A waiting record is a view of the batch it arrived in and keeps that batch
                // alive, so the branch holds the whole batch, however many records share it.
                HeldRows::Record(held) if first => (1, held.row.batch().estimated_bytes()),
                HeldRows::Record(_) => (1, 0),
            };
            self.add_rows(rows, bytes);
        });
        walked.change_context(ProcessorStatePageError::Admission)
    }
}
