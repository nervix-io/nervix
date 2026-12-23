//! Bounded inspection of immutable deduplicator and window publications.
//!
//! Layer: data plane.
//! - **Owns.** Capturing one generation per branch, retained-row paging, complete counts and
//!   Arrow sections for published keys, window inputs, headers and accumulator facts.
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

use std::collections::BTreeSet;

use arrow_array::{TimestampNanosecondArray, UInt32Array, builder::StringBuilder};
use arrow_schema::{FieldRef, Schema as ArrowSchema};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{
    AdmissionError, Cancellation, CpuForm, CpuSemaphore, Executor, MemoryClass, Reservation,
};
use nervix_models::{ProcessorStateSection, StateInspectionBranchSelection, StateInspectionCounts};
use nervix_primitives::sync::{Arc, StdArc};

#[cfg(test)]
use super::ReorderKeyPart;
use super::{
    BranchKey, NodeUnitRef, RelayProcessorOperationTemplate, Runtime, RuntimeStateKind, Timestamp,
    WindowAccumulatorPlan, WindowAggregateStorageKind, WindowArgumentColumns,
    checked_add_duration_to_timestamp,
    deduplicator::{PublishedDeduplicatorKey, PublishedKeys},
    processor_key_columns::{masked_key_bytes, named_key_column},
    processor_state_inspection::{
        PageReply, ProcessorStatePage, ProcessorStatePageBounds, ProcessorStatePageError,
        ProcessorStatePageMemory, ProcessorStatePageRead, ProcessorStateRun,
        ProcessorStateSectionColumns, ProcessorStateSelection, ProcessorStateTableFilter,
        ReplyMemory, extend_runs, held_row_bytes, map_processor_filter_error,
        memory as page_memory, payload_columns, timestamp_column,
    },
    published_generation::Generation,
    state_memory::{StateMemoryMeasure, slots as state_slots},
    state_table_filter::{
        ChunkColumns, STATE_TABLE_FILTER_CHUNK_ROWS, project_runtime_rows_column,
        typed_array_from_arrow,
    },
    state_table_read::Charging,
    window_state::{
        AdmittedWindowSnapshot, WindowAccumulatorSnapshot, WindowOpeningNeed,
        WindowProcessorStateSnapshot, WindowPublishedSnapshot, WindowSnapshotError,
        WindowSnapshotSchemas, decode_window_processor_layout, layout::WindowCheckpointLayout,
    },
    window_state_charge::WindowStateCharge,
};

mod capture;
mod columns;
mod page;
mod tables;
mod window;

#[cfg(test)]
use page::PublishedPageRequest;

#[cfg(test)]
mod cost_tests;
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

struct CapturedBranch {
    key: Option<BranchKey>,
    registration: [u8; 16],
    revision: u64,
    state: CapturedState,
}

enum CapturedState {
    Keys(StdArc<Generation<PublishedKeys>>),
    Window(StdArc<Generation<Option<WindowPublishedSnapshot>>>),
}

struct OpenBranch {
    key: Option<BranchKey>,
    registration: [u8; 16],
    revision: u64,
    state: OpenState,
}

enum OpenState {
    Keys(StdArc<Generation<PublishedKeys>>),
    Window(WindowRead),
}

enum WindowRead {
    Published(StdArc<Generation<Option<WindowPublishedSnapshot>>>),
    Decoded {
        admitted: Box<AdmittedWindowSnapshot>,
        source: StdArc<Generation<Option<WindowPublishedSnapshot>>>,
    },
}

impl WindowRead {
    fn snapshot(&self) -> ReadResult<Option<&WindowProcessorStateSnapshot>> {
        match self {
            Self::Decoded { admitted, .. } => Ok(Some(&admitted.snapshot)),
            Self::Published(generation) => match &generation.value {
                Some(WindowPublishedSnapshot::Live(snapshot)) => Ok(Some(snapshot)),
                None => Ok(None),
                Some(WindowPublishedSnapshot::Sealed(_)) => {
                    Err(Report::new(ProcessorStatePageError::Columns))
                }
            },
        }
    }
}

fn selected(selection: StateInspectionBranchSelection, key: &Option<BranchKey>) -> bool {
    match selection {
        StateInspectionBranchSelection::All => true,
        StateInspectionBranchSelection::Unparametrized => key.is_none(),
        StateInspectionBranchSelection::Branch(wanted) => {
            key.as_ref().is_some_and(|key| key.fingerprint() == wanted)
        }
    }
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

/// The published window and prepared accumulator plan of one selected branch.
#[derive(Clone, Copy)]
struct WindowBranch<'a> {
    key: &'a Option<BranchKey>,
    revision: u64,
    snapshot: &'a WindowProcessorStateSnapshot,
    plan: &'a WindowAccumulatorPlan,
    width: Option<std::time::Duration>,
}

struct KeyRow {
    key: Arc<super::DeduplicatorKey>,
    seen_at: Timestamp,
}

struct WindowRow {
    entry: super::window_state::WindowEntrySnapshot,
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

/// A row's logical page size, the buffers it builds, the row slot that retains its inputs,
/// and the additional body its owner may send.
struct PublishedRowCharge {
    logical: u64,
    columns: u64,
    slot: u64,
    body: u64,
}

/// One unit's bounded page, counting metadata separately from the retained records it describes.
struct PublishedPage {
    skip: u64,
    rows_left: usize,
    bytes_left: u64,
    returned: u64,
    previous_branch: Option<nervix_models::BranchKeyFingerprint>,
    last_branch: Option<nervix_models::BranchKeyFingerprint>,
    counts: StateInspectionCounts,
    resident: StateMemoryMeasure,
    generation: u64,
    digest: nervix_crypto::digest::Sha256,
    keys: Vec<KeyRow>,
    windows: Vec<WindowRow>,
    headers: Vec<HeaderRow>,
    structures: Vec<StructureRow>,
    runs: Vec<ProcessorStateRun>,
    examined_offsets: Vec<u64>,
    /// The bounded Arrow buffers of the selected rows and their metadata.
    column_bytes: u64,
    memory: Reservation,
    /// How the page reaches its reader, which decides what admitting a row also sets aside.
    reply: PageReply,
    /// The bytes set aside so far for the bodies of a reply to another node.
    bodies: u64,
}
