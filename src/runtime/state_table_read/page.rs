//! The rows one page of a state table takes, and the memory it takes them within.
//!
//! Layer: data plane.
//! - **Owns.** Taking rows into a page within its bounds, naming the branches they belong to, and
//!   what the page sets aside for a reply to another node.
//! - **Depends on.** What a kind of state says a row costs, the page's working memory and the bounds
//!   of a page descriptor.
//! - **Must not know.** How rows are found or judged, what other units hold, or how a reply is
//!   encoded.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]

use std::num::NonZeroUsize;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::Schema;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_execution::{
    COOPERATIVE_UNIT_BYTES, CpuForm, CpuSemaphore, Executor, MemoryClass, Reservation,
};
use nervix_interconnect::{PoolClass, StateTableDescriptorRoom};
use nervix_models::{
    StateTableBranchFailure, StateTableReach, StateTableRowPosition, StateTableRowPositions,
};
use nervix_primitives::sync::StdArc;

use super::{
    ReadResult, StateTableSource,
    driver::{Candidate, RowPosition as _},
    keys::PageKey,
};
use crate::{
    runtime::{
        BranchKey,
        processor_state_inspection::{
            ProcessorStatePageError,
            memory::{self as page_memory, VecGrowth},
        },
        state_table_filter::STATE_TABLE_FILTER_CHUNK_ROWS,
    },
    runtime_schema::{
        RuntimeRecordBatch, RuntimeRow, SNAPSHOT_SECTION_KEPT_BYTES_PER_ENCODED_BYTE,
        SectionFraming,
    },
};

/// How a page reaches its reader, which decides what taking a row also sets aside.
#[derive(Debug, Clone, Copy)]
pub(crate) enum StateTableReply {
    /// This node presents the page itself and writes its rows as Row frames.
    Local,
    /// Another node reads the page.
    Remote(RemoteStateTableReply),
}

/// What another node takes of a page it reads.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RemoteStateTableReply {
    /// The encoded bodies the reader takes beyond those of the page's first row.
    body_bytes: u32,
}

impl RemoteStateTableReply {
    /// The eight-byte little-endian length that frames a page stream's descriptor.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a page stream frames its descriptor with an eight-byte little-endian length"
        )
    )]
    pub(in crate::runtime) const DESCRIPTOR_LENGTH_BYTES: u64 = 8;

    /// The charge of the job that computes one body's digest: the least a bounded job carries.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a bounded executor job carries a charge of at least one byte"
        )
    )]
    pub(in crate::runtime) const DIGEST_JOB_BYTES: u64 = 1;

    /// The encoded bodies a page's reader prefers now. It holds them beside what their decoded
    /// batches keep. The preference leaves the decoder's per-byte working space within the page's
    /// scratch limit. The reader admits the bodies and decoded arrays together once it knows
    /// their lengths.
    pub(crate) fn preferred_body_bytes(executor: &Executor) -> u32 {
        let available = u64::from(StateTableReply::scratch_limit(executor));
        let per_byte = SNAPSHOT_SECTION_KEPT_BYTES_PER_ENCODED_BYTE
            .checked_add(1)
            .assured("one encoded byte has a bounded read charge");
        // A preference past what the request carries prefers every body length it can name.
        u32::try_from(available / per_byte).unwrap_or(u32::MAX)
    }

    /// What a page sets aside for its descriptor: the largest descriptor a bulk page stream
    /// carries, the length that frames it, and the job that computes each body's digest, one body
    /// at a time.
    fn descriptor_share(executor: &Executor) -> u64 {
        let framed = PoolClass::Bulk
            .payload_limit(executor)
            .checked_add(Self::DESCRIPTOR_LENGTH_BYTES)
            .assured("the bulk payload bound leaves room for its length");
        framed
            .checked_add(Self::DIGEST_JOB_BYTES)
            .assured("the bulk payload bound leaves room for its digest job")
    }

    /// The reply to a reader that has free memory for encoded bodies of `preferred_body_bytes`
    /// and takes none longer than `max_bytes`.
    pub(crate) fn new(preferred_body_bytes: u32, max_bytes: u32) -> Self {
        Self {
            body_bytes: preferred_body_bytes.min(max_bytes),
        }
    }
}

/// What a page of one table has left of the descriptor and the Arrow bodies it travels as.
#[derive(Debug, Clone, Copy)]
struct ReplyRoom {
    /// What the page may still put into its descriptor.
    room: StateTableDescriptorRoom,
    /// The most a body adds to the values of its rows.
    framing: SectionFraming,
    /// The encoded bodies the reader takes beyond those of the page's first row.
    body_bytes: u32,
}

impl ReplyRoom {
    /// The room of an empty page of rows in the columns of `layout`. A node whose messages cannot
    /// hold any page of the table refuses it.
    fn of(
        executor: &Executor,
        reply: RemoteStateTableReply,
        layout: &StdArc<Schema>,
    ) -> ReadResult<Self> {
        // Every column adds to a body, so the framing is that of this table and no estimate.
        let framing = RuntimeRecordBatch::snapshot_section_framing(layout)
            .change_context(ProcessorStatePageError::Columns)?;
        let too_large = || Report::new(ProcessorStatePageError::TooLarge);
        // A body within this many row bytes stays within the bound of one section once it is framed.
        let undivided = executor
            .limits()
            .snapshot_section_bytes
            .as_u64()
            .checked_sub(framing.section)
            .ok_or_else(too_large)?;
        let limit = PoolClass::Bulk.payload_limit(executor);
        Ok(Self {
            room: StateTableDescriptorRoom::new(limit, undivided).ok_or_else(too_large)?,
            framing,
            body_bytes: reply.body_bytes,
        })
    }

    /// The memory the bodies of rows of `row_bytes` are encoded within.
    fn bodies(&self, room: &StateTableDescriptorRoom, row_bytes: u64) -> Option<u64> {
        let bodies = room.most_bodies(row_bytes)?;
        let framing = self.framing.section.checked_mul(bodies)?;
        row_bytes.checked_add(framing)
    }
}

impl StateTableReply {
    /// A read holds its page, one working section and the encoded reply. The section limits
    /// cap the scratch independently of other reads and the node's memory classes.
    pub(crate) fn scratch_limit(executor: &Executor) -> u32 {
        let Some(bytes) = executor
            .limits()
            .snapshot_section_operation_bytes()
            .and_then(|bytes| bytes.checked_mul(2))
        else {
            return u32::MAX;
        };
        u32::try_from(bytes).unwrap_or(u32::MAX)
    }

    /// What a page begins with room for: `rows` rows of at most `bytes` together, the rows a
    /// condition judges together, and its reply. A page that needs more for its first row asks
    /// again, and one that needs more after that ends there.
    pub(crate) fn initial_share(self, executor: &Executor, rows: NonZeroUsize, bytes: u64) -> u64 {
        let free = u64::from(Self::scratch_limit(executor));
        match self.seed(executor, rows, bytes) {
            Some(seed) => seed.min(free),
            None => free,
        }
    }

    fn seed(self, executor: &Executor, rows: NonZeroUsize, bytes: u64) -> Option<u64> {
        let taken = Self::listed_bytes(rows.get())?.checked_add(bytes)?;
        // The condition also has the columns it reads of the rows it judges.
        let judged = Self::listed_bytes(STATE_TABLE_FILTER_CHUNK_ROWS)?
            .checked_add(COOPERATIVE_UNIT_BYTES)?;
        let page = taken.checked_add(judged)?;
        match self {
            Self::Local => Some(page),
            // The page measures the framing of its table's bodies once it knows the columns. Few
            // tables have so many that it is longer than the header of a sealed snapshot.
            Self::Remote(_) => page
                .checked_add(bytes)?
                .checked_add(RemoteStateTableReply::descriptor_share(executor))?
                .checked_add(executor.limits().snapshot_header_bytes.as_u64()),
        }
    }

    /// What the lists of a page take once they hold `rows` rows: a view of each row, its position,
    /// and the branch it may begin. The page charges what its own kind really lists.
    fn listed_bytes(rows: usize) -> Option<u64> {
        let views = VecGrowth::next::<RuntimeRow>(&Vec::new(), rows).ok()?;
        let positions = VecGrowth::next::<StateTableRowPosition>(&Vec::new(), rows).ok()?;
        let runs = VecGrowth::next::<StateTableRun>(&Vec::new(), rows).ok()?;
        views
            .bytes
            .checked_add(positions.bytes)?
            .checked_add(runs.bytes)
    }
}

/// The effective bounds of one page.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StateTablePageBounds {
    /// The most rows the page takes. It may take one at least, so a page that ends before its unit
    /// does has come further than where it began.
    pub(crate) rows: NonZeroUsize,
    /// The most bytes the values of the page's rows take together.
    pub(crate) bytes: u64,
    pub(crate) reply: StateTableReply,
}

/// One page of the rows a unit keeps in a state table.
pub(crate) struct StateTablePage {
    /// The branches of the page in key order, each with its share of the page's rows.
    pub(crate) runs: Vec<StateTableRun>,
    /// Where each row stands in its branch.
    pub(crate) positions: StateTableRowPositions,
    /// How far the page examined the unit's branches.
    pub(crate) reached: StateTableReach,
    /// The rows in the columns of the table's layout. A page without rows has none.
    pub(crate) batches: Vec<RecordBatch>,
    /// Branches whose WASM guest scan failed while other branches continued; always empty for
    /// native state tables.
    pub(crate) branch_failures: Vec<StateTableBranchFailure>,
    /// What the rows are held within.
    pub(crate) memory: Option<StateTablePageMemory>,
}

/// Accumulated rows, positions and per-branch failures from scanning a WASM guest state table.
pub(super) struct GuestScanPageParts {
    pub(super) runs: Vec<StateTableRun>,
    pub(super) positions: StateTableRowPositions,
    pub(super) reached: StateTableReach,
    pub(super) batches: Vec<RecordBatch>,
    pub(super) branch_failures: Vec<StateTableBranchFailure>,
    pub(super) row_bytes: u64,
}

impl StateTablePage {
    /// Wraps the rows, positions and per-branch failures produced by a WASM guest table scan with
    /// the bulk-memory reply reservation required when sending the page to another node.
    pub(super) async fn from_guest_scan(
        executor: &Executor,
        reply: StateTableReply,
        layout: &StdArc<Schema>,
        parts: GuestScanPageParts,
    ) -> ReadResult<Self> {
        let GuestScanPageParts {
            runs,
            positions,
            reached,
            batches,
            branch_failures,
            row_bytes,
        } = parts;
        let memory = match reply {
            StateTableReply::Local => None,
            StateTableReply::Remote(remote_reply) => {
                let remote = ReplyRoom::of(executor, remote_reply, layout)?;
                let mut room = remote.room;
                for failure in &branch_failures {
                    room = room
                        .with_branch_failure(failure, row_bytes)
                        .ok_or_else(|| Report::new(ProcessorStatePageError::TooLarge))?;
                }
                let descriptor_share = RemoteStateTableReply::descriptor_share(executor);
                let bodies_share = remote
                    .bodies(&room, row_bytes)
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?
                    .max(1);
                let total = descriptor_share
                    .checked_add(bodies_share)
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
                let reservation = executor
                    .reserve(MemoryClass::Commands, total)
                    .await
                    .change_context(ProcessorStatePageError::Admission)?;
                let (descriptor, rest) = reservation
                    .split(descriptor_share)
                    .change_context(ProcessorStatePageError::Admission)?;
                let (bodies, rest) = rest
                    .split(bodies_share)
                    .change_context(ProcessorStatePageError::Admission)?;
                Some(StateTablePageMemory {
                    _rows: rest,
                    reply: Some(ReplyMemory {
                        descriptor,
                        bodies,
                        framing: remote.framing.section,
                    }),
                })
            }
        };
        Ok(Self {
            runs,
            positions,
            reached,
            batches,
            branch_failures,
            memory,
        })
    }
}

/// The memory a page holds until its rows are presented or sent.
pub(crate) struct StateTablePageMemory {
    _rows: Reservation,
    reply: Option<ReplyMemory>,
}

/// What a page for another node set aside for its reply while it took its rows, so that encoding
/// the reply never waits for memory the page itself holds.
pub(in crate::runtime) struct ReplyMemory {
    /// Encodes the reply's descriptor.
    pub(in crate::runtime) descriptor: Reservation,
    /// Encodes the bodies: the bytes of every row, and the framing of each body.
    pub(in crate::runtime) bodies: Reservation,
    /// The most the framing of one body adds to its rows.
    pub(in crate::runtime) framing: u64,
}

impl StateTablePageMemory {
    /// The memory of a page received from another node.
    pub(in crate::runtime) fn received(rows: Reservation) -> Self {
        Self {
            _rows: rows,
            reply: None,
        }
    }

    /// Takes what the page set aside for its reply to another node.
    pub(in crate::runtime) fn take_reply(&mut self) -> Option<ReplyMemory> {
        self.reply.take()
    }
}

/// One branch of a page and how many of the page's rows are its own.
pub(crate) struct StateTableRun {
    pub(crate) branch: Option<BranchKey>,
    pub(crate) rows: usize,
}

/// Whether a page may go without what it charges.
///
/// A page that has examined nothing has nothing to answer with, so it runs again within a larger
/// share when a charge does not fit. A page that has examined something ends there instead, and
/// the read goes on with the next page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum Charging {
    Required,
    Optional,
}

impl Charging {
    /// Takes `bytes` of `class`, or nothing when the page goes without them.
    pub(in crate::runtime) async fn reserve(
        self,
        executor: &Executor,
        class: MemoryClass,
        bytes: u64,
    ) -> ReadResult<Option<Reservation>> {
        match self {
            Self::Required => {
                let charge = executor
                    .reserve(class, bytes)
                    .await
                    .change_context(ProcessorStatePageError::Admission)?;
                Ok(Some(charge))
            }
            Self::Optional => Ok(executor.try_reserve(class, bytes).ok()),
        }
    }

    /// Adds `bytes` to `memory`, and tells whether the page has them.
    pub(in crate::runtime) fn grow(self, memory: &mut Reservation, bytes: u64) -> ReadResult<bool> {
        let target = page_memory::add(memory.bytes(), bytes)?;
        match self {
            Self::Required => {
                memory
                    .grow_to(target)
                    .change_context(ProcessorStatePageError::Admission)?;
                Ok(true)
            }
            Self::Optional => Ok(memory.try_grow_to(target).is_ok()),
        }
    }
}

/// What taking one row into a page allocates.
pub(in crate::runtime) struct RowCharge {
    /// Gathering the row into the page's columns.
    pub(in crate::runtime) columns: u64,
    /// The row's values in an encoded body.
    pub(in crate::runtime) body: u64,
}

/// The rows of a page in the columns of its table.
pub(in crate::runtime) struct PageColumns {
    pub(in crate::runtime) columns: Vec<ArrayRef>,
    /// Whether the columns hold each of the page's rows, in the page's order. Only a source that
    /// copies its rows as late as this can find one gone, and says so. The others hold them all.
    pub(in crate::runtime) held: Option<Vec<bool>>,
}

impl From<Vec<ArrayRef>> for PageColumns {
    /// Columns that hold every row of the page.
    fn from(columns: Vec<ArrayRef>) -> Self {
        Self {
            columns,
            held: None,
        }
    }
}

/// The rows a page has taken so far.
pub(super) struct PageRows<S: StateTableSource> {
    memory: Reservation,
    /// What the page sets aside for its reply, when another node reads it.
    reply: Option<ReplyRoom>,
    rows_left: usize,
    bytes_left: u64,
    /// What a page that stays on this node may still name, when it names every branch: as much as
    /// the one message takes in which a page for another node names its own. A page that names no
    /// other branches than those of its rows names no more than it has rows.
    names_left: Option<u64>,
    rows: Vec<S::Row>,
    positions: Vec<S::Position>,
    runs: Vec<StateTableRun>,
    /// The bytes charged for gathering the rows into columns.
    columns: u64,
    /// The bytes of the rows in their bodies, without what frames each body.
    row_bytes: u64,
}

impl<S: StateTableSource> PageRows<S> {
    /// An empty page of rows in the columns of `layout`. One that travels sets its descriptor aside
    /// before anything else.
    pub(super) fn begin(
        executor: &Executor,
        bounds: StateTablePageBounds,
        layout: &StdArc<Schema>,
        names_every_branch: bool,
    ) -> ReadResult<Self> {
        let mut memory = executor.charge_nothing(MemoryClass::Commands);
        let mut reply = None;
        let mut names_left = None;
        match bounds.reply {
            StateTableReply::Local => {
                if names_every_branch {
                    names_left = Some(PoolClass::Bulk.payload_limit(executor));
                }
            }
            StateTableReply::Remote(remote) => {
                let descriptor = RemoteStateTableReply::descriptor_share(executor);
                page_memory::require(&mut memory, descriptor)?;
                reply = Some(ReplyRoom::of(executor, remote, layout)?);
            }
        }
        Ok(Self {
            memory,
            reply,
            rows_left: bounds.rows.get(),
            bytes_left: bounds.bytes,
            names_left,
            rows: Vec::new(),
            positions: Vec::new(),
            runs: Vec::new(),
            columns: 0,
            row_bytes: 0,
        })
    }

    /// How many more rows the page may take.
    pub(super) fn rows_left(&self) -> usize {
        self.rows_left
    }

    /// Makes room for the position of `branch`, which the page may end at.
    pub(super) fn come_to(&mut self, branch: &PageKey, charging: Charging) -> ReadResult<bool> {
        let Some(reply) = &mut self.reply else {
            return Ok(true);
        };
        match reply
            .room
            .at_position(branch.position_bytes(), self.row_bytes)
        {
            Some(room) => {
                reply.room = room;
                Ok(true)
            }
            None => Self::past_descriptor(charging),
        }
    }

    /// Names `branch` in the page, whether or not the page takes a row of it.
    pub(super) fn name(&mut self, branch: &PageKey, charging: Charging) -> ReadResult<bool> {
        if self.runs.last().is_some_and(|run| run.is_of(branch)) {
            return Ok(true);
        }
        let mut names_left = self.names_left;
        if let Some(left) = &mut names_left {
            let name = StateTableDescriptorRoom::run_bytes(branch.descriptor_bytes()?)
                .ok_or_else(Self::overflow)?;
            *left = match (left.checked_sub(name), charging) {
                (Some(left), _) => left,
                // A page that could not name its first branch would never come past it.
                (None, Charging::Required) => 0,
                (None, Charging::Optional) => return Ok(false),
            };
        }
        let mut reply = self.reply;
        if let Some(remote) = &mut reply {
            let key = branch.descriptor_bytes()?;
            let Some(room) = remote.room.with_run(key, self.row_bytes) else {
                return Self::past_descriptor(charging);
            };
            remote.room = room;
        }
        let growth = VecGrowth::next(&self.runs, 1)?;
        if !charging.grow(&mut self.memory, growth.bytes)? {
            return Ok(false);
        }
        growth.allocate(&mut self.runs);
        self.reply = reply;
        self.names_left = names_left;
        self.runs.push(StateTableRun {
            branch: branch.key().cloned(),
            rows: 0,
        });
        Ok(true)
    }

    /// Takes one row of `branch`, and tells whether the page had room for it.
    pub(super) fn take(
        &mut self,
        source: &S,
        branch: &PageKey,
        candidate: Candidate<S>,
        charging: Charging,
    ) -> ReadResult<bool> {
        if self.rows_left == 0 {
            return Ok(false);
        }
        if candidate.bytes > self.bytes_left {
            return match charging {
                Charging::Required => Err(Report::new(ProcessorStatePageError::TooLarge)),
                Charging::Optional => Ok(false),
            };
        }
        let named = self.runs.len();
        if !self.name(branch, charging)? {
            return Ok(false);
        }
        let taken = self.take_named(source, candidate, charging)?;
        if !taken {
            self.runs.truncate(named);
        }
        Ok(taken)
    }

    /// Takes one row of the branch the page named last.
    fn take_named(
        &mut self,
        source: &S,
        candidate: Candidate<S>,
        charging: Charging,
    ) -> ReadResult<bool> {
        let row = source.charge(&candidate.row, candidate.bytes, self.rows.is_empty())?;
        let rows = VecGrowth::next(&self.rows, 1)?;
        let positions = VecGrowth::next(&self.positions, 1)?;
        let mut charge = page_memory::add(row.columns, rows.bytes)?;
        charge = page_memory::add(charge, positions.bytes)?;
        let mut reply = self.reply;
        let mut row_bytes = self.row_bytes;
        if let Some(remote) = &mut reply {
            row_bytes = page_memory::add(row_bytes, row.body)?;
            row_bytes = page_memory::add(row_bytes, remote.framing.row)?;
            let Some(room) = remote.room.with_row(row_bytes) else {
                return Self::past_descriptor(charging);
            };
            let bodies = remote.bodies(&room, row_bytes).ok_or_else(Self::overflow)?;
            // A page of one row is encoded regardless, and its exact length then decides.
            if !self.rows.is_empty() && bodies > u64::from(remote.body_bytes) {
                return Ok(false);
            }
            let held = remote
                .bodies(&remote.room, self.row_bytes)
                .ok_or_else(Self::overflow)?;
            let added = bodies
                .checked_sub(held)
                .assured("a page with one more row has no fewer or shorter bodies");
            charge = page_memory::add(charge, added)?;
            remote.room = room;
        }
        if !charging.grow(&mut self.memory, charge)? {
            return Ok(false);
        }
        rows.allocate(&mut self.rows);
        positions.allocate(&mut self.positions);
        self.reply = reply;
        self.row_bytes = row_bytes;
        self.columns = page_memory::add(self.columns, row.columns)?;
        self.rows_left = self
            .rows_left
            .checked_sub(1)
            .assured("a full page takes no row");
        self.bytes_left = self
            .bytes_left
            .checked_sub(candidate.bytes)
            .assured("a page takes no row past its bytes");
        self.rows.push(candidate.row);
        self.positions.push(candidate.position);
        let run = self
            .runs
            .last_mut()
            .assured("a page names a branch before it takes one of its rows");
        run.rows = run
            .rows
            .checked_add(1)
            .assured("a page's row limit bounds its runs");
        Ok(true)
    }

    /// What it means that a descriptor has no room left: a page that holds something ends there,
    /// and nothing can name what does not fit a descriptor of its own.
    fn past_descriptor(charging: Charging) -> ReadResult<bool> {
        match charging {
            Charging::Required => Err(Report::new(ProcessorStatePageError::TooLarge)),
            Charging::Optional => Ok(false),
        }
    }

    fn overflow() -> Report<ProcessorStatePageError> {
        Report::new(ProcessorStatePageError::Admission)
    }

    /// Gathers the rows into the columns of `layout`, and leaves what the page set aside for its
    /// reply.
    pub(super) async fn finish(
        self,
        executor: &Executor,
        source: S,
        layout: StdArc<Schema>,
        reached: StateTableReach,
    ) -> ReadResult<StateTablePage> {
        let Self {
            memory,
            reply,
            rows,
            mut positions,
            mut runs,
            columns: admitted,
            row_bytes,
            ..
        } = self;
        let gathered = if rows.is_empty() {
            GatheredRows {
                memory,
                batches: Vec::new(),
                held: None,
            }
        } else {
            executor
                .run(
                    CpuForm::Behind(CpuSemaphore::Control),
                    memory,
                    move |memory, cancellation| {
                        let PageColumns { columns, held } = source.columns(rows, cancellation)?;
                        page_memory::assert_buffers(columns.iter(), admitted);
                        let batch = RecordBatch::try_new(layout, columns)
                            .change_context(ProcessorStatePageError::Columns)?;
                        let mut batches = Vec::new();
                        if batch.num_rows() > 0 {
                            batches.push(batch);
                        }
                        Ok::<_, Report<ProcessorStatePageError>>(GatheredRows {
                            memory,
                            batches,
                            held,
                        })
                    },
                )
                .await
                .change_context(ProcessorStatePageError::Admission)??
        };
        if let Some(held) = &gathered.held {
            leave_out(held, &mut runs, &mut positions);
        }
        let (memory, reply) = match reply {
            None => (gathered.memory, None),
            Some(remote) => {
                let bodies = remote
                    .bodies(&remote.room, row_bytes)
                    .ok_or_else(Self::overflow)?;
                let (descriptor, rest) = gathered
                    .memory
                    .split(RemoteStateTableReply::descriptor_share(executor))
                    .change_context(ProcessorStatePageError::Admission)?;
                let (bodies, rest) = rest
                    .split(bodies)
                    .change_context(ProcessorStatePageError::Admission)?;
                let reply = ReplyMemory {
                    descriptor,
                    bodies,
                    framing: remote.framing.section,
                };
                (rest, Some(reply))
            }
        };
        Ok(StateTablePage {
            runs,
            positions: S::Position::list(positions),
            reached,
            batches: gathered.batches,
            branch_failures: Vec::new(),
            memory: Some(StateTablePageMemory {
                _rows: memory,
                reply,
            }),
        })
    }
}

/// A page's rows in columns, and the memory that holds them.
struct GatheredRows {
    memory: Reservation,
    /// None for a page without rows.
    batches: Vec<RecordBatch>,
    held: Option<Vec<bool>>,
}

/// Takes the rows that are not `held` out of the page. A branch that loses all of its rows is no
/// longer named, as if the page had come to it after they were gone.
fn leave_out<P>(held: &[bool], runs: &mut Vec<StateTableRun>, positions: &mut Vec<P>) {
    let mut of_positions = held.iter();
    positions.retain(|_| of_positions.next() == Some(&true));
    let mut of_runs = held.iter();
    runs.retain_mut(|run| {
        let named = run.rows;
        run.rows = of_runs.by_ref().take(named).filter(|held| **held).count();
        run.rows > 0 || named == 0
    });
}

impl StateTableRun {
    fn is_of(&self, branch: &PageKey) -> bool {
        self.branch.as_ref().map(BranchKey::fingerprint) == branch.key().map(BranchKey::fingerprint)
    }
}
