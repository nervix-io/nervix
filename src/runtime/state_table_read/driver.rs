//! The examination of a unit's branches and rows for one page of a state table.
//!
//! Layer: data plane.
//! - **Owns.** The order of the examination, judging a condition over the rows it comes to, when a
//!   page ends, and how far it has come.
//! - **Depends on.** The branches of a unit in key order, the rows a kind of state lists for one of
//!   them, the state-table filter and bounded execution admission.
//! - **Must not know.** Where a kind keeps its state, how a page is encoded, or what other units
//!   answered.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]

use std::future::Future;

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_execution::{
    COOPERATIVE_UNIT_BYTES, Cancellation, CooperativeUnits, Executor, MemoryClass, Reservation,
    yield_unit,
};
use nervix_models::{
    BranchKeyPosition, HeldRowPosition, SeenKeyPosition, StateTableBranchPosition,
    StateTableBranchRows, StateTableReach, StateTableRowPosition, StateTableRowPositions,
};
use nervix_primitives::time::{Instant, timeout_at};
use nervix_vm::{RowSelection, TypedArray};

use super::{
    ReadResult, StateTableRead,
    keys::{BranchRow, NextBranch, PageBranches, PageKey, UnitBranches},
    page::{Charging, PageColumns, PageRows, RowCharge, StateTablePage},
    progress::ReadProgress,
};
use crate::runtime::{
    processor_state_inspection::{
        ProcessorStatePageError, ProcessorStateTableFilter, map_processor_filter_error,
        memory::VecGrowth,
    },
    state_table_filter::{ChunkColumns, FilterChunk, STATE_TABLE_FILTER_CHUNK_ROWS},
};

/// How one kind of state table finds and lists the rows of a branch.
pub(in crate::runtime) trait StateTableSource:
    Send + Sync + Sized + 'static
{
    /// What the source holds of a branch while its rows are examined.
    type Branch: Send + Sync;
    /// One row, with everything it refers to.
    type Row: Send + Sync + 'static;
    type Position: RowPosition;

    /// Whether finding a branch costs less than asking a condition about its key.
    const OPENS_FREELY: bool = false;

    /// Finds what the unit holds of one branch as it is now.
    fn open(
        &mut self,
        executor: &Executor,
        key: &PageKey,
        limits: StepLimits<'_>,
    ) -> impl Future<Output = ReadResult<Opened<Self::Branch>>> + Send;

    /// The branch's rows after `after`, in the order this kind gives them.
    fn rows<'a>(
        &'a self,
        branch: &'a Self::Branch,
        after: Option<Self::Position>,
    ) -> impl Iterator<Item = ReadResult<RowStep<Self::Position, Self::Row>>> + Send + 'a;

    /// The bytes the values of a row take.
    fn bytes(&self, row: &Self::Row) -> ReadResult<u64>;

    /// What a page allocates for a row whose values take `bytes`. The `first` row also takes what
    /// the page's columns begin with.
    fn charge(&self, row: &Self::Row, bytes: u64, first: bool) -> ReadResult<RowCharge>;

    /// The state column at `index`, for a condition that reads it.
    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a Self::Row> + Clone,
    ) -> ReadResult<TypedArray>;

    /// The column of the field at `index` of the key the rows carry beside their state, as those of
    /// a reorderer and of a correlator do.
    fn key_column<'a>(
        &'a self,
        _index: usize,
        _rows: impl ExactSizeIterator<Item = &'a Self::Row> + Clone,
    ) -> ReadResult<TypedArray> {
        Err(Report::new(ProcessorStatePageError::Filter))
    }

    /// Gathers the page's rows, of which there is at least one, into the table's columns: those of
    /// its state in the order the table declares them, then those of a key its rows carry.
    fn columns(self, rows: Vec<Self::Row>, cancellation: &Cancellation) -> ReadResult<PageColumns>;

    /// Whether the branches the unit was found without really have no state in it. A unit whose
    /// state was loaded or taken away while the page was read cannot say so.
    fn confirm(&self) -> ReadResult<()> {
        Ok(())
    }
}

/// What a page may take for its next step. It goes without a step once it has something to answer
/// with, and until then it takes as long over one as that needs.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct StepLimits<'a> {
    pub(in crate::runtime) charging: Charging,
    /// The instant the page ends a step it can go without.
    deadline: Instant,
    progress: &'a ReadProgress,
}

impl StepLimits<'_> {
    /// Awaits `work` that the page does itself, or answers nothing when it ends without that.
    pub(in crate::runtime) async fn work<T>(self, work: impl Future<Output = T>) -> Option<T> {
        match self.charging {
            Charging::Required => Some(work.await),
            Charging::Optional => self.by_deadline(work).await,
        }
    }

    /// Awaits what `others` do for the page, or answers nothing when it ends without that.
    pub(in crate::runtime) async fn wait_for<T>(
        self,
        others: impl Future<Output = T>,
    ) -> Option<T> {
        match self.charging {
            Charging::Required => Some(self.progress.wait_for(others).await),
            Charging::Optional => self.by_deadline(others).await,
        }
    }

    async fn by_deadline<T>(self, step: impl Future<Output = T>) -> Option<T> {
        nervix_primitives::declare_timer!(
            deadline,
            "Bounds a step that a page can go without by the read's time limit",
            timeout_at(self.deadline, step),
        )
        .await
        .ok()
    }
}

/// What a source found of one branch.
pub(in crate::runtime) enum Opened<B> {
    Held(B),
    /// The unit holds no state of the branch.
    Absent,
    /// The page has no room or no time to find out.
    Full,
}

impl<B> Opened<B> {
    pub(in crate::runtime) fn map<T>(self, held: impl FnOnce(B) -> T) -> Opened<T> {
        match self {
            Self::Held(branch) => Opened::Held(held(branch)),
            Self::Absent => Opened::Absent,
            Self::Full => Opened::Full,
        }
    }
}

/// What a source comes to next among the rows of a branch.
pub(in crate::runtime) enum RowStep<P, R> {
    Row {
        position: P,
        row: R,
    },
    /// A row that an earlier page examined, that the table no longer shows, or whose turn comes
    /// later. The source went through `bytes` of its values to find that out.
    Passed {
        bytes: u64,
    },
}

/// Where a row of one kind stands in its branch.
pub(in crate::runtime) trait RowPosition: Copy + Send + Sync + 'static {
    /// This kind's position, or nothing when `position` is one of another kind.
    fn read(position: StateTableRowPosition) -> Option<Self>;

    /// What a read that came to this row has examined of its branch.
    fn through(self) -> StateTableBranchRows;

    fn list(positions: Vec<Self>) -> StateTableRowPositions;
}

/// The position of the only row a branch keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct OnlyRow;

impl RowPosition for OnlyRow {
    fn read(_: StateTableRowPosition) -> Option<Self> {
        None
    }

    fn through(self) -> StateTableBranchRows {
        StateTableBranchRows::All
    }

    fn list(_: Vec<Self>) -> StateTableRowPositions {
        StateTableRowPositions::OnePerBranch
    }
}

/// The sequence number a window admitted a row under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct WindowSequence(pub(in crate::runtime) u64);

impl RowPosition for WindowSequence {
    fn read(position: StateTableRowPosition) -> Option<Self> {
        match position {
            StateTableRowPosition::Sequence(sequence) => Some(Self(sequence)),
            _ => None,
        }
    }

    fn through(self) -> StateTableBranchRows {
        StateTableBranchRows::Through(StateTableRowPosition::Sequence(self.0))
    }

    fn list(positions: Vec<Self>) -> StateTableRowPositions {
        let sequences = positions.into_iter().map(|position| position.0).collect();
        StateTableRowPositions::Sequences(sequences)
    }
}

/// The index of an accumulator among those a window's plan declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct AccumulatorIndex(pub(in crate::runtime) u32);

impl RowPosition for AccumulatorIndex {
    fn read(position: StateTableRowPosition) -> Option<Self> {
        match position {
            StateTableRowPosition::Accumulator(index) => Some(Self(index)),
            _ => None,
        }
    }

    fn through(self) -> StateTableBranchRows {
        StateTableBranchRows::Through(StateTableRowPosition::Accumulator(self.0))
    }

    fn list(positions: Vec<Self>) -> StateTableRowPositions {
        let indexes = positions.into_iter().map(|position| position.0).collect();
        StateTableRowPositions::Accumulators(indexes)
    }
}

/// The number of a record among those its correlator side ever held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct HeldRecordNumber(pub(in crate::runtime) u64);

impl RowPosition for HeldRecordNumber {
    fn read(position: StateTableRowPosition) -> Option<Self> {
        match position {
            StateTableRowPosition::HeldRecord(number) => Some(Self(number)),
            _ => None,
        }
    }

    fn through(self) -> StateTableBranchRows {
        StateTableBranchRows::Through(StateTableRowPosition::HeldRecord(self.0))
    }

    fn list(positions: Vec<Self>) -> StateTableRowPositions {
        let numbers = positions.into_iter().map(|position| position.0).collect();
        StateTableRowPositions::HeldRecords(numbers)
    }
}

impl RowPosition for HeldRowPosition {
    fn read(position: StateTableRowPosition) -> Option<Self> {
        match position {
            StateTableRowPosition::HeldRow(row) => Some(row),
            _ => None,
        }
    }

    fn through(self) -> StateTableBranchRows {
        StateTableBranchRows::Through(StateTableRowPosition::HeldRow(self))
    }

    fn list(positions: Vec<Self>) -> StateTableRowPositions {
        StateTableRowPositions::HeldRows(positions)
    }
}

impl RowPosition for SeenKeyPosition {
    fn read(position: StateTableRowPosition) -> Option<Self> {
        match position {
            StateTableRowPosition::SeenKey(key) => Some(key),
            _ => None,
        }
    }

    fn through(self) -> StateTableBranchRows {
        StateTableBranchRows::Through(StateTableRowPosition::SeenKey(self))
    }

    fn list(positions: Vec<Self>) -> StateTableRowPositions {
        StateTableRowPositions::SeenKeys(positions)
    }
}

/// Examines the branches of `page` in order and returns the rows `read` selects among theirs.
pub(in crate::runtime) async fn read_page<S: StateTableSource>(
    executor: &Executor,
    mut source: S,
    page: PageBranches,
    read: &StateTableRead<'_>,
    progress: &ReadProgress,
) -> ReadResult<StateTablePage> {
    let PageBranches {
        mut branches,
        after,
    } = page;
    let mut resume = None;
    if let Some(BranchRow { branch, row }) = after {
        let Some(position) = S::Position::read(row) else {
            return Err(Report::new(ProcessorStatePageError::Position));
        };
        resume = Some(Resume { branch, position });
    }
    let mut examination = Examination {
        executor,
        condition: Condition::of::<S>(read),
        names_every_branch: read.names_every_branch,
        deadline: read.deadline,
        page: PageRows::begin(executor, read.bounds, &read.layout, read.names_every_branch)?,
        chunk: Chunk::empty(executor),
        judged_together: 1,
        examined: Examined {
            reached: None,
            progress,
        },
    };
    let flow = examination
        .examine(&mut source, &mut branches, resume)
        .await?;
    source.confirm()?;
    let Examination {
        page,
        chunk,
        examined,
        ..
    } = examination;
    drop(chunk);
    let reached = match flow {
        Flow::GoOn => StateTableReach::End,
        Flow::Stop => {
            let Reached { branch, rows } = examined.reached.assured(
                "a page may take at least one row, and it takes what it needs until it has \
                 examined something, so it stops early only after that",
            );
            StateTableReach::Branch(StateTableBranchPosition {
                branch: branch.position(),
                rows,
            })
        }
    };
    page.finish(executor, source, read.layout.clone(), reached)
        .await
}

/// Where in the middle of a branch a page goes on.
struct Resume<P> {
    branch: Option<BranchKeyPosition>,
    position: P,
}

/// What the read's condition is asked about.
#[derive(Clone, Copy)]
enum Condition<'a> {
    None,
    /// A condition that reads the key alone, asked once for each branch before the branch is
    /// opened.
    OfKeys(&'a ProcessorStateTableFilter),
    OfRows(&'a ProcessorStateTableFilter),
}

impl<'a> Condition<'a> {
    fn of<S: StateTableSource>(read: &'a StateTableRead<'_>) -> Self {
        match &read.condition {
            None => Self::None,
            Some(condition) if read.judges_rows::<S>() => Self::OfRows(condition),
            Some(condition) => Self::OfKeys(condition),
        }
    }
}

impl StateTableRead<'_> {
    /// Whether the read asks a condition about the rows of `S`. A page returns the very rows it
    /// asked about, so such a source keeps what they are made of until the page has their columns.
    pub(in crate::runtime) fn judges_rows<S: StateTableSource>(&self) -> bool {
        let Some(condition) = &self.condition else {
            return false;
        };
        // A page that names every branch must open each of them. Its reader then keeps one copy of
        // the branch, so the condition says which of its rows the reader gets.
        S::OPENS_FREELY || self.names_every_branch || !condition.filter.is_branch_only_invariant()
    }
}

/// Whether an examination goes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flow {
    GoOn,
    /// The page has no room or no time for what comes next.
    Stop,
}

/// The last branch a page examined, and which of its rows.
struct Reached {
    branch: PageKey,
    rows: StateTableBranchRows,
}

/// How far a page has come.
struct Examined<'a> {
    reached: Option<Reached>,
    progress: &'a ReadProgress,
}

impl Examined<'_> {
    fn reach(&mut self, branch: PageKey, rows: StateTableBranchRows) {
        self.reached = Some(Reached { branch, rows });
        self.progress.examine();
    }

    /// A page that has examined nothing cannot answer without what it charges.
    fn charging(&self) -> Charging {
        match self.reached {
            None => Charging::Required,
            Some(_) => Charging::Optional,
        }
    }
}

/// A row the examination has come to and not judged yet.
pub(super) struct Candidate<S: StateTableSource> {
    pub(super) position: S::Position,
    pub(super) row: S::Row,
    pub(super) bytes: u64,
}

/// Rows of consecutive branches that a condition judges together.
struct Chunk<S: StateTableSource> {
    memory: Reservation,
    branches: Vec<ChunkBranch>,
    rows: Vec<Candidate<S>>,
    /// The bytes of the rows, and of the keys a condition may read beside them.
    bytes: u64,
    /// The last branch the examination has finished since the chunk's last row.
    finished: Option<PageKey>,
}

/// One branch of a chunk, and how many of the chunk's rows are its own.
struct ChunkBranch {
    key: PageKey,
    rows: usize,
}

impl<S: StateTableSource> Chunk<S> {
    fn empty(executor: &Executor) -> Self {
        Self {
            memory: executor.charge_nothing(MemoryClass::Commands),
            branches: Vec::new(),
            rows: Vec::new(),
            bytes: 0,
            finished: None,
        }
    }

    /// Whether judging the chunk brings the page further. The branch the examination is still in
    /// does not count before it has given the chunk a row.
    fn brings_further(&self) -> bool {
        !self.rows.is_empty() || self.finished.is_some() || self.branches.len() > 1
    }

    /// Whether another row of `bytes` is judged together with the chunk's, of which there are at
    /// most `limit`. Any row is judged alone.
    fn joins(&self, bytes: u64, limit: usize) -> bool {
        if self.branches.is_empty() {
            return true;
        }
        let fits = self
            .bytes
            .checked_add(bytes)
            .is_some_and(|bytes| bytes <= COOPERATIVE_UNIT_BYTES);
        fits && self.rows.len() < limit && self.branches.len() < STATE_TABLE_FILTER_CHUNK_ROWS
    }

    /// Makes room for one more branch and row. The first ones are charged as `charging` says. A
    /// chunk that has rows is judged as it is when there is no room for more.
    fn make_room(&mut self, charging: Charging) -> ReadResult<bool> {
        let branches = VecGrowth::next(&self.branches, 1)?;
        let rows = VecGrowth::next(&self.rows, 1)?;
        let bytes = branches
            .bytes
            .checked_add(rows.bytes)
            .assured("the slots of one chunk are addressable");
        let charging = if self.rows.capacity() == 0 {
            charging
        } else {
            Charging::Optional
        };
        if !charging.grow(&mut self.memory, bytes)? {
            return Ok(false);
        }
        branches.allocate(&mut self.branches);
        rows.allocate(&mut self.rows);
        Ok(true)
    }

    /// Comes to `key`, which has had no row in the chunk so far.
    fn begin_branch(&mut self, key: PageKey) {
        self.finished = None;
        self.branches.push(ChunkBranch { key, rows: 0 });
    }

    fn push(&mut self, candidate: Candidate<S>, key_bytes: u64) {
        self.bytes = [candidate.bytes, key_bytes]
            .into_iter()
            .try_fold(self.bytes, u64::checked_add)
            .assured("a chunk holds one row or a cooperative unit of bytes");
        self.rows.push(candidate);
        let branch = self
            .branches
            .last_mut()
            .assured("a chunk comes to a branch before it takes one of its rows");
        branch.rows = branch
            .rows
            .checked_add(1)
            .assured("a chunk's row limit bounds its branches");
    }

    /// The key of each row's branch.
    fn row_keys(&self) -> impl Iterator<Item = &PageKey> + Clone {
        self.branches
            .iter()
            .flat_map(|branch| std::iter::repeat_n(&branch.key, branch.rows))
    }
}

/// One page's examination of the branches of its unit.
struct Examination<'a, S: StateTableSource> {
    executor: &'a Executor,
    condition: Condition<'a>,
    names_every_branch: bool,
    /// The instant the page stops looking for rows, once it has something to answer with.
    deadline: Instant,
    page: PageRows<S>,
    chunk: Chunk<S>,
    /// How many rows the condition is asked about at once. The number doubles with each answer, so
    /// a condition too slow to judge a full chunk within the read's time limit still brings every
    /// page some rows further.
    judged_together: usize,
    examined: Examined<'a>,
}

impl<S: StateTableSource> Examination<'_, S> {
    /// Examines branch after branch until none is left or the page stops.
    async fn examine(
        &mut self,
        source: &mut S,
        branches: &mut UnitBranches,
        mut resume: Option<Resume<S::Position>>,
    ) -> ReadResult<Flow> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.is_out_of_time() {
                self.judge_chunk(source).await?;
                return Ok(Flow::Stop);
            }
            let Some(next) = branches.next() else {
                return self.judge_chunk(source).await;
            };
            self.examined.progress.come_to_branch();
            let key = match next {
                NextBranch::Listed(key) => key,
                NextBranch::Elsewhere(key) => {
                    resume = None;
                    if !self.page.come_to(&key, self.charging())? {
                        self.judge_chunk(source).await?;
                        return Ok(Flow::Stop);
                    }
                    self.finish(key);
                    continue;
                }
            };
            let after = match resume.take() {
                Some(resume) if resume.branch == key.position() => Some(resume.position),
                _ => None,
            };
            if let Flow::Stop = self.examine_branch(source, key, after).await? {
                return Ok(Flow::Stop);
            }
        }
    }

    /// Examines the rows of one branch after `after`.
    async fn examine_branch(
        &mut self,
        source: &mut S,
        key: PageKey,
        after: Option<S::Position>,
    ) -> ReadResult<Flow> {
        if !self.page.come_to(&key, self.charging())? {
            self.judge_chunk(source).await?;
            return Ok(Flow::Stop);
        }
        if let Condition::OfKeys(condition) = self.condition {
            // A full page asks about no further branch. The next page does.
            let holds = if self.page.rows_left() == 0 {
                None
            } else {
                self.judge_key(condition, &key).await?
            };
            match holds {
                Some(true) => {}
                Some(false) => {
                    self.finish(key);
                    return Ok(Flow::GoOn);
                }
                None => {
                    self.judge_chunk(source).await?;
                    return Ok(Flow::Stop);
                }
            }
        }
        let limits = self.limits(self.charging());
        let branch = match source.open(self.executor, &key, limits).await? {
            Opened::Held(branch) => branch,
            Opened::Absent => {
                self.finish(key);
                return Ok(Flow::GoOn);
            }
            Opened::Full => {
                self.judge_chunk(source).await?;
                return Ok(Flow::Stop);
            }
        };
        self.examine_rows(source, key, &branch, after).await
    }

    async fn examine_rows(
        &mut self,
        source: &S,
        key: PageKey,
        branch: &S::Branch,
        after: Option<S::Position>,
    ) -> ReadResult<Flow> {
        let key_bytes = key.position_bytes();
        let mut begun = false;
        if self.names_every_branch {
            if !self.chunk.make_room(self.examined.charging())? {
                if let Flow::Stop = self.judge_chunk(source).await? {
                    return Ok(Flow::Stop);
                }
                if !self.chunk.make_room(self.examined.charging())? {
                    return Ok(Flow::Stop);
                }
            }
            self.chunk.begin_branch(key.clone());
            begun = true;
        }
        let mut passed = CooperativeUnits::new();
        for step in source.rows(branch, after) {
            let (position, row) = match step? {
                RowStep::Row { position, row } => (position, row),
                RowStep::Passed { bytes } => {
                    // One row may stand behind millions the page only passes, so the page looks at
                    // the clock while it does.
                    let unit_ended = passed.item_of_bytes(bytes).await;
                    if unit_ended && self.is_out_of_time() {
                        self.judge_chunk(source).await?;
                        return Ok(Flow::Stop);
                    }
                    continue;
                }
            };
            if self.page.rows_left() == 0 {
                // This row shows that the table goes on, so the page says where.
                self.judge_chunk(source).await?;
                return Ok(Flow::Stop);
            }
            let bytes = source.bytes(&row)?;
            let judged = bytes
                .checked_add(key_bytes)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
            let joins = self.chunk.joins(judged, self.chunk_rows())
                && self.chunk.make_room(self.examined.charging())?;
            if !joins {
                if let Flow::Stop = self.judge_chunk(source).await? {
                    return Ok(Flow::Stop);
                }
                begun = false;
                if self.is_out_of_time() || !self.chunk.make_room(self.examined.charging())? {
                    return Ok(Flow::Stop);
                }
                if self.page.rows_left() == 0 {
                    return Ok(Flow::Stop);
                }
            }
            if !begun {
                self.chunk.begin_branch(key.clone());
                begun = true;
            }
            let candidate = Candidate {
                position,
                row,
                bytes,
            };
            self.chunk.push(candidate, key_bytes);
        }
        self.finish(key);
        Ok(Flow::GoOn)
    }

    /// Whether the page can end here and have come further than the one before it. Rows that wait
    /// to be judged are something to answer with.
    fn has_answer(&self) -> bool {
        self.examined.reached.is_some() || self.chunk.brings_further()
    }

    /// How the page charges what it comes to next. One that has something to answer with ends
    /// rather than run again within a larger share.
    fn charging(&self) -> Charging {
        if self.has_answer() {
            Charging::Optional
        } else {
            Charging::Required
        }
    }

    /// The limits of a step whose charge is of this kind.
    fn limits(&self, charging: Charging) -> StepLimits<'_> {
        StepLimits {
            charging,
            deadline: self.deadline,
            progress: self.examined.progress,
        }
    }

    /// How many rows are judged together. Without a condition, as many as the page may still take.
    fn chunk_rows(&self) -> usize {
        match self.condition {
            Condition::OfRows(_) => self.judged_together,
            Condition::None | Condition::OfKeys(_) => {
                STATE_TABLE_FILTER_CHUNK_ROWS.min(self.page.rows_left())
            }
        }
    }

    /// Whether the page has something to answer with and no time to go on.
    fn is_out_of_time(&self) -> bool {
        self.has_answer() && Instant::now() >= self.deadline
    }

    /// The examination has come past the last row of `key`.
    fn finish(&mut self, key: PageKey) {
        if self.chunk.branches.is_empty() {
            self.examined.reach(key, StateTableBranchRows::All);
        } else {
            self.chunk.finished = Some(key);
        }
    }

    /// Judges the rows the chunk holds, and takes those the condition selects into the page.
    async fn judge_chunk(&mut self, source: &S) -> ReadResult<Flow> {
        let Some(selection) = self.select(source).await? else {
            return Ok(Flow::Stop);
        };
        let Self {
            page,
            chunk,
            examined,
            names_every_branch,
            ..
        } = self;
        chunk.bytes = 0;
        let finished = chunk.finished.take();
        let mut selected = selection.iter().peekable();
        let mut rows = chunk.rows.drain(..).enumerate();
        let mut branches = chunk.branches.drain(..).peekable();
        while let Some(ChunkBranch { key, rows: count }) = branches.next() {
            let mut through = None;
            let mut has_room = true;
            for (index, candidate) in rows.by_ref().take(count) {
                let position = candidate.position;
                if selected.next_if_eq(&index).is_some() {
                    let charging = match through {
                        None => examined.charging(),
                        Some(_) => Charging::Optional,
                    };
                    has_room = page.take(source, &key, candidate, charging)?;
                }
                if !has_room {
                    break;
                }
                through = Some(position);
            }
            // The examination has come past the branch's last row once it went on from the branch.
            let ended = has_room && (branches.peek().is_some() || finished.is_some());
            let examined_rows = if ended {
                Some(StateTableBranchRows::All)
            } else {
                through.map(RowPosition::through)
            };
            if let Some(examined_rows) = examined_rows {
                if *names_every_branch && !page.name(&key, examined.charging())? {
                    return Ok(Flow::Stop);
                }
                examined.reach(key, examined_rows);
            }
            if !has_room {
                return Ok(Flow::Stop);
            }
        }
        drop(rows);
        if let Some(finished) = finished {
            examined.reach(finished, StateTableBranchRows::All);
        }
        yield_unit().await;
        Ok(Flow::GoOn)
    }

    /// Which of the chunk's rows the condition holds for, or nothing without room or time to ask.
    async fn select(&mut self, source: &S) -> ReadResult<Option<RowSelection>> {
        let rows = self.chunk.rows.len();
        let Condition::OfRows(condition) = self.condition else {
            return Ok(Some(RowSelection::All(rows)));
        };
        if rows == 0 {
            return Ok(Some(RowSelection::All(0)));
        }
        let charging = self.examined.charging();
        // The columns a condition reads repeat values of the rows and of their keys.
        let memory = charging
            .reserve(
                self.executor,
                MemoryClass::Commands,
                self.chunk.bytes.max(1),
            )
            .await?;
        let Some(memory) = memory else {
            return Ok(None);
        };
        let filter = &condition.filter;
        let values = self.chunk.rows.iter().map(|candidate| &candidate.row);
        let branch = filter
            .project_mixed_branch_columns(self.chunk.row_keys().map(PageKey::key), rows)
            .map_err(map_processor_filter_error)?;
        let mut state = Vec::with_capacity(filter.state_columns().len());
        for index in filter.state_columns() {
            state.push(source.state_column(*index, values.clone())?);
        }
        let mut key = Vec::with_capacity(filter.key_columns().len());
        for index in filter.key_columns() {
            key.push(source.key_column(*index, values.clone())?);
        }
        let columns = ChunkColumns { branch, state, key };
        let chunk = filter
            .chunk(condition.partition, columns, rows)
            .map_err(map_processor_filter_error)?;
        let selection = self.evaluate(condition, chunk, memory, charging).await?;
        if selection.is_some() {
            self.judged_together = self
                .judged_together
                .checked_mul(2)
                .assured("the rows judged together are at most a full chunk")
                .min(STATE_TABLE_FILTER_CHUNK_ROWS);
        }
        Ok(selection)
    }

    /// Whether the condition holds for `key`, or nothing without room or time to ask.
    async fn judge_key(
        &self,
        condition: &ProcessorStateTableFilter,
        key: &PageKey,
    ) -> ReadResult<Option<bool>> {
        let charging = self.charging();
        let memory = charging
            .reserve(
                self.executor,
                MemoryClass::Commands,
                key.position_bytes().max(1),
            )
            .await?;
        let Some(memory) = memory else {
            return Ok(None);
        };
        let branch = condition
            .filter
            .project_single_branch_columns(key.key(), 1)
            .map_err(map_processor_filter_error)?;
        let columns = ChunkColumns {
            branch,
            state: Vec::new(),
            key: Vec::new(),
        };
        let chunk = condition
            .filter
            .chunk(condition.partition, columns, 1)
            .map_err(map_processor_filter_error)?;
        let selection = self.evaluate(condition, chunk, memory, charging).await?;
        Ok(selection.map(|selection| !selection.is_empty()))
    }

    /// Asks the condition about `chunk`, whose columns were projected within `memory`.
    async fn evaluate(
        &self,
        condition: &ProcessorStateTableFilter,
        chunk: FilterChunk<'_>,
        mut memory: Reservation,
        charging: Charging,
    ) -> ReadResult<Option<RowSelection>> {
        if let Some(missing) = chunk.bytes().checked_sub(memory.bytes())
            && !charging.grow(&mut memory, missing)?
        {
            return Ok(None);
        }
        // A condition can wait for the data path, and a function an operator wrote can take as long
        // as it likes. Neither is work of the page.
        let judged = self
            .limits(charging)
            .wait_for(chunk.judge(self.executor, memory, condition.now))
            .await;
        match judged {
            Some(judged) => {
                let judged = judged.map_err(map_processor_filter_error)?;
                Ok(Some(judged.into_matched()))
            }
            None => Ok(None),
        }
    }
}
