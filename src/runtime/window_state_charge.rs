//! The state charge that bounds a branch-local window before admission.
//!
//! Layer: data plane.
//! - **Owns.** Counting retained Arrow allocations, row handles, branch keys and reserved sketch
//!   panes under the window's existing MAX STATE SIZE accounting rule, for the rows a window is
//!   about to hold and for those it published.
//! - **Depends on.** Prepared window plans, Arrow row views and evaluated argument columns.
//! - **Must not know.** Models, Plexus, placement, how a snapshot is stored, acknowledgement policy
//!   or rendering.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns window state accounting")
)]

use std::collections::BTreeSet;

use ahash::{HashSet, HashSetExt as _};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::sync::Arc;

use super::{
    BranchKey, WindowAccumulatorPlan, WindowArgumentColumns, WindowPaneLayout,
    WindowProcessorError, window_processor::record_timestamp, window_state::WindowEntrySnapshot,
};
use crate::runtime_schema::{RuntimeRecordBatch, RuntimeRow};

/// What a window's plan adds to the charge of its rows. A window that declares `MAX STATE SIZE`
/// publishes it with its rows, so that whoever reads them counts them as their admission did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WindowChargeRule {
    /// Absent for a window without sketches.
    sketches: Option<SketchReservation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SketchReservation {
    layout: WindowPaneLayout,
    /// What the sketches of all routes reserve for one pane.
    pane_bytes: u64,
}

impl WindowChargeRule {
    pub(super) fn of(plan: &WindowAccumulatorPlan) -> Self {
        let Some(layout) = plan.sketch_layout else {
            return Self { sketches: None };
        };
        let mut pane_bytes = 0_u64;
        for sketch in plan.demands().iter().filter_map(|demand| demand.sketch) {
            let reserved = u64::try_from(sketch.reserved_bytes())
                .assured("a sketch of a validated capacity reserves fewer than 2^64 bytes");
            pane_bytes = pane_bytes
                .checked_add(reserved)
                .assured("the sketches a statement can write reserve fewer than 2^64 bytes");
        }
        Self {
            sketches: Some(SketchReservation { layout, pane_bytes }),
        }
    }

    /// The rule of a window whose `plan` limits its state. None without a limit, which nothing
    /// counts for.
    pub(super) fn limiting(plan: &WindowAccumulatorPlan) -> Option<Self> {
        plan.max_state_bytes?;
        Some(Self::of(plan))
    }
}

/// One complete accounting cut of a branch's window, sharing each Arrow allocation's charge once.
pub(super) struct WindowStateCharge {
    rule: WindowChargeRule,
    rows: u128,
    panes: BTreeSet<i64>,
    /// What the branch key takes in each row. Every row of a window carries the key of its branch.
    key_bytes: Option<u128>,
    charged_arguments: HashSet<*const WindowArgumentColumns>,
    charged_batches: HashSet<*const RuntimeRecordBatch>,
}

impl WindowStateCharge {
    pub(super) fn new(rule: WindowChargeRule) -> Self {
        Self {
            rule,
            rows: 1024,
            panes: BTreeSet::new(),
            key_bytes: None,
            charged_arguments: HashSet::new(),
            charged_batches: HashSet::new(),
        }
    }

    /// Charges `record` of the branch `key` with its `arguments`.
    pub(super) fn admit(
        &mut self,
        key: &Option<BranchKey>,
        record: &RuntimeRow,
        arguments: &Arc<WindowArgumentColumns>,
    ) {
        if self.charged_arguments.insert(Arc::as_ptr(arguments)) {
            self.add(arguments.allocated_bytes());
        }
        self.admit_row(key, record);
    }

    /// Charges a row of a published window as [`Self::admit`] charges the live row it copies.
    pub(super) fn admit_published(&mut self, entry: &WindowEntrySnapshot) {
        let arguments = entry.arguments.batch();
        // A batch of arguments is never one of input rows, so one set tells both apart.
        if self.charged_batches.insert(Arc::as_ptr(arguments)) {
            self.add(WindowArgumentColumns::published_bytes(arguments));
        }
        self.admit_row(&entry.key, &entry.record);
    }

    /// The bytes that count against `MAX STATE SIZE`, refused for more panes than the window's
    /// width and step can keep.
    pub(super) fn finish(self) -> error_stack::Result<u128, WindowProcessorError> {
        if let Some(SketchReservation { layout, .. }) = self.rule.sketches {
            let panes = self.panes.len();
            if u64::try_from(panes).assured("addressable pane count fits u64")
                > layout.maximum_panes
            {
                return Err(Report::new(WindowProcessorError::PaneLimitExceeded {
                    panes,
                    limit: layout.maximum_panes,
                }));
            }
        }
        Ok(self.bytes())
    }

    /// The bytes that count against `MAX STATE SIZE`.
    pub(super) fn bytes(&self) -> u128 {
        let Some(SketchReservation { pane_bytes, .. }) = self.rule.sketches else {
            return self.rows;
        };
        // Emission merges the retained panes into one more sketch while they remain live.
        let pane_allocations = u128::try_from(self.panes.len())
            .assured("addressable pane count fits u128")
            .checked_add(1)
            .assured("addressable panes and one merged sketch fit u128");
        let reserved = u128::from(pane_bytes)
            .checked_mul(pane_allocations)
            .assured("configured sketch bounds fit u128");
        self.rows
            .checked_add(reserved)
            .assured("configured sketch bounds and addressable rows fit u128")
    }

    fn admit_row(&mut self, key: &Option<BranchKey>, record: &RuntimeRow) {
        let key_bytes = match self.key_bytes {
            Some(bytes) => bytes,
            None => {
                let bytes = u128::try_from(format!("{key:?}").len())
                    .assured("an addressable branch key fits u128");
                self.key_bytes = Some(bytes);
                bytes
            }
        };
        self.add(key_bytes);
        self.add(Self::row_header_bytes(record));
        let batch = record.batch();
        if self.charged_batches.insert(Arc::as_ptr(batch)) {
            self.add(Self::batch_bytes(batch));
        }
        if let Some(SketchReservation { layout, .. }) = self.rule.sketches {
            self.panes
                .insert(layout.pane_of(record_timestamp(record).unix_nanos()));
        }
    }

    fn add(&mut self, bytes: u128) {
        self.rows = self
            .rows
            .checked_add(bytes)
            .assured("addressable retained or incoming allocations fit u128");
    }

    /// A restored snapshot may hold each retained input row in its own one-row Arrow batch.
    /// Reserve array and batch headers per row so an admitted branch also fits after handoff.
    fn row_header_bytes(record: &RuntimeRow) -> u128 {
        let record_columns = u128::try_from(record.batch().batch().num_columns())
            .assured("an addressable Arrow schema has fewer than 2^128 fields");
        let row_handles = record_columns
            .checked_add(1)
            .assured("an addressable Arrow schema's field count fits u128");
        row_handles
            .checked_mul(256)
            .assured("an addressable Arrow schema's row headers fit u128")
    }

    /// What one input batch takes as it is, or as the restored shape of its rows may take, whichever
    /// is more.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "Arrow arrays supply allocation and slice sizes for the \
                                   immutable retained batch; no callback executes operator code")
    )]
    fn batch_bytes(batch: &RuntimeRecordBatch) -> u128 {
        let mut actual = 0_u128;
        let mut logical = 0_u128;
        for column in batch.batch().columns() {
            actual = actual
                .checked_add(
                    u128::try_from(column.get_array_memory_size())
                        .assured("an addressable Arrow allocation fits u128"),
                )
                .assured("addressable Arrow record allocations fit u128");
            logical = logical
                .checked_add(
                    u128::try_from(
                        column
                            .to_data()
                            .get_slice_memory_size()
                            .assured("a validated Arrow record has bounded slice memory"),
                    )
                    .assured("an addressable Arrow slice fits u128"),
                )
                .assured("addressable Arrow record slices fit u128");
        }
        let rows = u128::try_from(batch.batch().num_rows())
            .assured("an addressable Arrow batch length fits u128");
        let columns = u128::try_from(batch.batch().num_columns())
            .assured("an addressable Arrow schema has fewer than 2^128 fields");
        let elements = rows
            .checked_mul(columns)
            .assured("an addressable Arrow batch's element count fits u128");
        let headers = elements
            .checked_mul(128)
            .assured("an addressable Arrow batch's array headers fit u128");
        let payload = logical
            .checked_mul(2)
            .assured("an addressable Arrow batch's doubled payload fits u128");
        let estimated = payload
            .checked_add(headers)
            .assured("an addressable Arrow batch's restored shape fits u128");
        actual.max(estimated)
    }
}
