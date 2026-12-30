//! Reading and counting what deduplicators and window processors publish.
//!
//! Layer: data plane.
//! - **Owns.** The state tables of published keys and windows, and their complete counts.
//! - **Depends on.** Prepared processor plans, published generations, native window decoding,
//!   the production window charge and the bulk executor.
//! - **Must not know.** Models, Plexus, Row frames, sessions or presentation formats.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns published state observation")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "explicit operator reads retain immutable publications"
    )
)]

use arrow_array::{TimestampNanosecondArray, UInt32Array, builder::StringBuilder};
use arrow_schema::{FieldRef, Schema as ArrowSchema};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{
    AdmissionError, Cancellation, CpuForm, CpuSemaphore, Executor, MemoryClass, Reservation,
};
use nervix_models::ProcessorStateSection;
use nervix_primitives::sync::{Arc, StdArc};

use super::{
    BranchKey, DomainName, NodeUnitRef, RelayProcessorOperationTemplate, Runtime, RuntimeStateKind,
    RuntimeStatePlacement, Timestamp, WindowAccumulatorPlan, WindowAggregateStorageKind,
    WindowArgumentColumns, checked_add_duration_to_timestamp,
    deduplicator::{PublishedDeduplicatorKey, PublishedKeys},
    processor_key_columns::{masked_key_bytes, named_key_column},
    processor_state_inspection::{
        ProcessorStatePageError, held_row_bytes, map_processor_filter_error, memory as page_memory,
        payload_columns, timestamp_column,
    },
    published_generation::Generation,
    state_table_filter::{
        deduplicator_key_column, project_runtime_rows_column, typed_array_from_arrow,
    },
    state_table_read::Charging,
    window_state::{
        AdmittedWindowSnapshot, WindowAccumulatorSnapshot, WindowOpeningNeed,
        WindowProcessorStateSnapshot, WindowPublishedSnapshot, WindowSnapshotError,
        WindowSnapshotSchemas, decode_window_processor_layout, layout::WindowCheckpointLayout,
    },
    window_state_charge::{WindowChargeRule, WindowStateCharge},
};

mod counts;
mod key_order;
mod opening;
mod tables;
mod window;

#[cfg(test)]
mod cost_tests;
#[cfg(test)]
mod fixtures;
#[cfg(test)]
mod tests;

type ReadResult<T> = error_stack::Result<T, ProcessorStatePageError>;

/// The typed projection of the installed processor plan used by an observation.
enum ReadPlan {
    Keys {
        fields: Vec<FieldRef>,
        masked_widths: Vec<u64>,
        max_time: std::time::Duration,
    },
    Window {
        input: StdArc<ArrowSchema>,
        arguments: StdArc<ArrowSchema>,
        plan: WindowAccumulatorPlan,
        width: Option<std::time::Duration>,
    },
}

fn add_bytes(first: u64, second: u64) -> ReadResult<u64> {
    first
        .checked_add(second)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))
}

fn reserve_bytes(memory: &mut Reservation, bytes: u64) -> ReadResult<()> {
    let total = memory
        .bytes()
        .checked_add(bytes)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
    memory
        .grow_to(total)
        .change_context(ProcessorStatePageError::Admission)
}

/// The window one branch published, and the plan its processor runs by.
#[derive(Clone, Copy)]
struct WindowBranch<'a> {
    key: &'a Option<BranchKey>,
    revision: u64,
    snapshot: &'a WindowProcessorStateSnapshot,
    plan: &'a WindowAccumulatorPlan,
    width: Option<std::time::Duration>,
}

#[derive(Clone, Copy)]
struct HeaderRow {
    revision: u64,
    rows: u64,
    first: Option<u64>,
    next: u64,
    incarnation: Option<u64>,
    due: Option<Timestamp>,
    bytes: u64,
}

#[derive(Clone, Copy)]
struct StructureRow {
    index: u32,
    kind: WindowAggregateStorageKind,
    count: u64,
}

/// The logical size of a metadata row, the buffers it builds, and what it adds to the body that
/// carries it to another node.
struct MetadataRowCharge {
    logical: u64,
    columns: u64,
    body: u64,
}
