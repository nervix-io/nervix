//! A holder's report of the batches it holds to its line of the node's held memory.
//!
//! Layer: data plane.
//! - **Owns.** The line and claim a holder of relay batches resolves when it is bound, and what one
//!   buffer of batches counts in that line while it holds them.
//! - **Depends on.** The executor's held memory, the Arrow claim adapter and relay batches.
//! - **Must not know.** Which buffer, branch or route holds a batch, or when it lets go.
//!
//! A holder that takes a batch nothing counted yet, such as a program's output, claims its buffers
//! so they count in the node's total; a batch a relay delivered is claimed already. Either way the
//! holder's line counts what the batch carries for exactly as long as the holder keeps it: every
//! count gives itself back when it is dropped, so no exit path leaves a count behind.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "reports batches a holder keeps to the node's held memory"
    )
)]

use arrow_array::RecordBatch;
use meticulous::OptionExt as _;
use nervix_execution::{Executor, HeldBytes, HeldLine};
use nervix_models::HeldMemoryHolder;

use super::RelayRecordBatch;
use crate::runtime_schema::{ArrowBackings, HeldArrowPool};

/// Where holders of one kind report the batches they hold, resolved when the holder is bound.
#[derive(Debug, Clone)]
pub(super) struct HeldBatchLine {
    line: HeldLine,
    pool: HeldArrowPool,
}

impl HeldBatchLine {
    /// The line of `holder`'s kind on `executor`'s node.
    pub(super) fn of(executor: &Executor, holder: HeldMemoryHolder) -> Self {
        Self {
            line: executor.held_memory().line(holder),
            pool: HeldArrowPool::of(executor),
        }
    }

    /// A line of `holder`'s kind that no node shows, for a holder a test builds on its own.
    #[cfg(test)]
    pub(super) fn detached(holder: HeldMemoryHolder) -> Self {
        let memory = nervix_execution::HeldMemory::new();
        Self {
            line: memory.line(holder),
            pool: HeldArrowPool::new(memory),
        }
    }

    /// Count `batch` as held from now until the returned guard is dropped, claiming its buffers
    /// unless a holder before this one did.
    pub(super) fn hold(&self, batch: &mut RelayRecordBatch) -> HeldBytes {
        batch.claim_once(&self.pool);
        self.line.hold_shared(batch.held_bytes())
    }

    /// Count what `computed` holds beyond the buffers it shares with `source`, the batch its columns
    /// were computed from, from now until the returned guard is dropped. The holder of `source`
    /// counts the shared ones.
    pub(super) fn hold_computed(&self, computed: &RecordBatch, source: &RecordBatch) -> HeldBytes {
        let mut held = ArrowBackings::default();
        held.include_batch(computed);
        let mut counted = ArrowBackings::default();
        counted.include_batch(source);
        held.claim_outside(&counted, &self.pool);
        self.line.hold_shared(held.bytes_outside(&counted))
    }

    /// An empty count of what one buffer of batches holds.
    pub(super) fn buffer(&self) -> HeldBatches {
        HeldBatches {
            held: self.line.hold_shared(0),
            pool: self.pool.clone(),
        }
    }
}

/// What one buffer of batches holds, in its line, until it lets them go or is dropped.
///
/// A copy of the buffer counts its batches again, as the copy holds them too.
#[derive(Debug, Clone)]
pub(super) struct HeldBatches {
    held: HeldBytes,
    pool: HeldArrowPool,
}

impl HeldBatches {
    /// Count `batch` as this buffer's, claiming its buffers unless a holder before this one did.
    pub(super) fn take(&mut self, batch: &mut RelayRecordBatch) {
        batch.claim_once(&self.pool);
        self.add(batch.held_bytes());
    }

    /// The buffer lets every batch it holds go.
    pub(super) fn release_all(&mut self) {
        self.held.resize(0);
    }

    fn add(&mut self, bytes: u64) {
        self.held.resize(
            self.held
                .bytes()
                .checked_add(bytes)
                .assured("the batches one buffer holds in memory fit in u64"),
        );
    }
}
