//! What one page of a state table returns, and how a read goes on from one page to the next.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The driver's contracts over rows a test lists itself: rows come in the order of
//!   their branches' keys and of their positions, a page goes on in the middle of a branch, a row
//!   that lasts through a read arrives exactly once however the state changes meanwhile, and a page
//!   ends at its bounds, at its deadline and where its memory runs out, but never before it has
//!   come further than the one before it. Only what others do for it can end it before that.
//! - **Depends on.** The page driver, a branch table a test controls, the state-table filter and
//!   bounded execution admission.
//! - **Must not know.** What a kind of state keeps, or how a page travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::pending,
    num::NonZeroUsize,
    ops::Bound,
    time::Duration,
};

use arrow_array::{
    ArrayRef, Int64Array, UInt64Array,
    builder::StringBuilder,
    cast::AsArray as _,
    types::{Int64Type, UInt64Type},
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_execution::{COOPERATIVE_UNIT_BYTES, Cancellation, ExecutionConfig, MemoryClass};
use nervix_interconnect::PoolClass;
use nervix_models::{
    ParseAsType, SchemaField, StateTableBranchRows, StateTableReach, StateTableRowPosition,
    StateTableRowPositions,
};
use nervix_primitives::{
    sync::{Arc, blocking},
    time::timeout,
};
use nervix_vm::TypedArray;
use nonzero_ext::nonzero;

use super::{
    fixtures::{PATIENCE, TableNode, column, layout, read_to_end, tenant, tenant_of},
    keys::NextBranch,
    *,
};
use crate::{
    runtime::{
        parametrizer_partition::tenant_order, processor_state_inspection::memory as page_memory,
        state_table_filter::typed_array_from_arrow,
    },
    runtime_schema::{RuntimeRecordBatch, RuntimeValue},
};

/// The columns of the state under test.
fn columns() -> [SchemaField; 3] {
    [
        column("sequence", ParseAsType::U64),
        column("reading", ParseAsType::I64),
        column("note", ParseAsType::String),
    ]
}

/// One row of the state under test.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ListedRow {
    /// The number the row was admitted under, which says where it stands in its branch.
    sequence: u64,
    /// What tells the row from every other one the state ever had.
    reading: i64,
    /// How long the row's note is.
    width: usize,
}

/// A row and the branch it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PlacedRow {
    tenant: String,
    row: ListedRow,
}

impl PlacedRow {
    /// Whether the table lists this row before `other`.
    fn precedes(&self, other: &Self) -> bool {
        (&self.tenant, self.row.sequence) < (&other.tenant, other.row.sequence)
    }
}

/// What the task of one branch does to its state.
#[derive(Debug, Clone, Copy)]
enum Change {
    /// The branch admits a row, and begins with it when it was not there.
    Admit { tenant: &'static str, width: usize },
    /// The branch gives up its oldest row.
    Forget { tenant: &'static str },
    /// The branch ends.
    End { tenant: &'static str },
}

#[derive(Default)]
struct ListedBranch {
    admitted: u64,
    rows: VecDeque<ListedRow>,
    /// How many times a page goes through a cooperative unit of what it does not return before it
    /// comes to the first row, as it does with the keys a deduplicator keeps past their time.
    passed: usize,
}

/// A branch as a page opened it.
struct OpenedRows {
    passed: usize,
    rows: Vec<ListedRow>,
}

/// What the branches of a test's node keep, and what pages asked of it.
#[derive(Default)]
struct ListedState {
    branches: BTreeMap<String, ListedBranch>,
    /// The branch whose task answers no page.
    silent: Option<&'static str>,
    /// Every row there ever was, at the index its reading names.
    admitted: Vec<PlacedRow>,
    /// What the branches do while pages are read, one change before each branch a page opens.
    changes: VecDeque<Change>,
    /// The branches pages opened, in the order they did.
    opened: Vec<OpenedBranch>,
    /// How many branches the last page came to, whether it opened them or not.
    examined: u64,
}

struct OpenedBranch {
    tenant: String,
    charging: Charging,
}

impl ListedState {
    /// The branch of `tenant` admits a row with a note of `width` bytes.
    fn admit(&mut self, tenant: &str, width: usize) {
        let branch = self.branches.entry(tenant.to_owned()).or_default();
        let row = ListedRow {
            sequence: branch.admitted,
            reading: i64::try_from(self.admitted.len()).assured("a test admits a handful of rows"),
            width,
        };
        branch.admitted = branch
            .admitted
            .checked_add(1)
            .assured("a test admits a handful of rows");
        branch.rows.push_back(row);
        self.admitted.push(PlacedRow {
            tenant: tenant.to_owned(),
            row,
        });
    }

    fn apply(&mut self, change: Change) {
        match change {
            Change::Admit { tenant, width } => self.admit(tenant, width),
            Change::Forget { tenant } => {
                if let Some(branch) = self.branches.get_mut(tenant) {
                    branch.rows.pop_front();
                }
            }
            Change::End { tenant } => {
                self.branches.remove(tenant);
            }
        }
    }
}

/// The state under test as a kind of state table, which a test keeps a handle on.
#[derive(Clone)]
struct ListedRows {
    state: Arc<blocking::Mutex<ListedState>>,
}

/// One branch of a test's state and how many rows it begins with.
struct Begun<'a> {
    tenant: &'a str,
    rows: usize,
}

impl ListedRows {
    /// A state whose branches begin with rows that have notes of `width` bytes.
    fn of<'a>(width: usize, branches: impl IntoIterator<Item = Begun<'a>>) -> Self {
        let mut state = ListedState::default();
        for Begun { tenant, rows } in branches {
            for _ in 0..rows {
                state.admit(tenant, width);
            }
        }
        Self {
            state: Arc::new(blocking::Mutex::new(state)),
        }
    }

    /// Has a page go through `units` cooperative units of the branch before its first row.
    fn pass_before(&self, tenant: &str, units: usize) {
        let mut state = self.state.lock();
        let branch = state.branches.get_mut(tenant);
        branch.assured("the test began the branch").passed = units;
    }

    /// The rows the state has now, in the order the table lists them.
    fn rows(&self) -> Vec<PlacedRow> {
        let state = self.state.lock();
        let mut rows = Vec::new();
        for (tenant, branch) in &state.branches {
            rows.extend(branch.rows.iter().map(|row| PlacedRow {
                tenant: tenant.clone(),
                row: *row,
            }));
        }
        rows
    }

    /// Takes the branches pages have opened since they were asked for last.
    fn take_opened(&self) -> Vec<OpenedBranch> {
        std::mem::take(&mut self.state.lock().opened)
    }

    fn opened_tenants(&self) -> Vec<String> {
        let opened = self.take_opened().into_iter();
        opened.map(|branch| branch.tenant).collect()
    }

    /// Reads the page `read` asks for within `executor`.
    async fn page(
        &self,
        node: &TableNode,
        executor: &Executor,
        read: &StateTableRead<'_>,
    ) -> ReadResult<StateTablePage> {
        let progress = ReadProgress::default();
        let attempt = progress.begin(executor);
        let branches = node.branches(read);
        let page = read_page(attempt.executor(), self.clone(), branches, read, &progress).await;
        self.state.lock().examined = progress.branches();
        page
    }

    /// Asks for a page as its owner does, which gives it up once it has waited for others for
    /// `limit` and has nothing to answer with.
    async fn owned_page(
        &self,
        node: &TableNode,
        read: &StateTableRead<'_>,
        limit: Duration,
    ) -> Option<StateTablePage> {
        let executor = executor();
        let progress = ReadProgress::default();
        let page = async {
            let attempt = progress.begin(&executor);
            let branches = node.branches(read);
            read_page(attempt.executor(), self.clone(), branches, read, &progress).await
        };
        let page = timeout(PATIENCE, progress.answer_of(page, soon(limit)))
            .await
            .assured("a page ends or is given up");
        page.map(|page| page.assured("a page with room for its first row is read"))
    }

    /// How many branches the last page came to.
    fn examined(&self) -> u64 {
        self.state.lock().examined
    }

    /// Reads the table from `read` on until it ends.
    async fn pages(&self, node: &TableNode, read: StateTableRead<'_>) -> Vec<StateTablePage> {
        let executor = executor();
        read_to_end(read, async |read| {
            self.page(node, &executor, read)
                .await
                .assured("a page with room for its first row is read")
        })
        .await
    }
}

fn notes<'a>(rows: impl ExactSizeIterator<Item = &'a ListedRow> + Clone) -> ArrayRef {
    let bytes = rows.clone().map(|row| row.width).sum();
    let mut notes = StringBuilder::with_capacity(rows.len(), bytes);
    for row in rows {
        notes.append_value("x".repeat(row.width));
    }
    StdArc::new(notes.finish())
}

impl StateTableSource for ListedRows {
    type Branch = OpenedRows;
    type Row = ListedRow;
    type Position = WindowSequence;

    async fn open(
        &mut self,
        _executor: &Executor,
        key: &PageKey,
        limits: StepLimits<'_>,
    ) -> ReadResult<Opened<OpenedRows>> {
        let tenant = tenant_of(key.key());
        let silent = self.state.lock().silent == Some(tenant.as_str());
        if silent && limits.wait_for(pending::<()>()).await.is_none() {
            return Ok(Opened::Full);
        }
        let mut state = self.state.lock();
        if let Some(change) = state.changes.pop_front() {
            state.apply(change);
        }
        let opened = match state.branches.get(&tenant) {
            Some(branch) => Opened::Held(OpenedRows {
                passed: branch.passed,
                rows: branch.rows.iter().copied().collect(),
            }),
            None => Opened::Absent,
        };
        state.opened.push(OpenedBranch {
            tenant,
            charging: limits.charging,
        });
        Ok(opened)
    }

    fn rows<'a>(
        &'a self,
        branch: &'a OpenedRows,
        after: Option<WindowSequence>,
    ) -> impl Iterator<Item = ReadResult<RowStep<WindowSequence, ListedRow>>> + Send + 'a {
        let passed = std::iter::repeat_with(|| {
            Ok(RowStep::Passed {
                bytes: COOPERATIVE_UNIT_BYTES,
            })
        });
        let rows = branch.rows.iter().map(move |row| {
            let examined = after.is_some_and(|WindowSequence(after)| row.sequence <= after);
            if examined {
                return Ok(RowStep::Passed { bytes: 0 });
            }
            Ok(RowStep::Row {
                position: WindowSequence(row.sequence),
                row: *row,
            })
        });
        passed.take(branch.passed).chain(rows)
    }

    fn bytes(&self, row: &ListedRow) -> ReadResult<u64> {
        let numbers = page_memory::slots::<u64>(2)?;
        page_memory::add(numbers, page_memory::slots::<u8>(row.width)?)
    }

    fn charge(&self, _row: &ListedRow, bytes: u64, first: bool) -> ReadResult<RowCharge> {
        let values = page_memory::add(bytes, page_memory::offset_slots(1, first)?)?;
        Ok(RowCharge {
            columns: page_memory::fixed_columns(values, 4, first)?,
            body: bytes,
        })
    }

    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a ListedRow> + Clone,
    ) -> ReadResult<TypedArray> {
        let column: ArrayRef = match index {
            0 => StdArc::new(UInt64Array::from_iter_values(rows.map(|row| row.sequence))),
            1 => StdArc::new(Int64Array::from_iter_values(rows.map(|row| row.reading))),
            2 => notes(rows),
            _ => return Err(Report::new(ProcessorStatePageError::Filter)),
        };
        typed_array_from_arrow(column)
            .map_err(crate::runtime::processor_state_inspection::map_processor_filter_error)
    }

    fn columns(
        self,
        rows: Vec<ListedRow>,
        _cancellation: &Cancellation,
    ) -> ReadResult<PageColumns> {
        let sequences = UInt64Array::from_iter_values(rows.iter().map(|row| row.sequence));
        let readings = Int64Array::from_iter_values(rows.iter().map(|row| row.reading));
        let columns: Vec<ArrayRef> = vec![
            StdArc::new(sequences),
            StdArc::new(readings),
            notes(rows.iter()),
        ];
        Ok(columns.into())
    }
}

fn executor() -> Executor {
    Executor::new(ExecutionConfig::default()).assured("the default bounds are valid")
}

fn soon(time: Duration) -> Instant {
    Instant::now()
        .checked_add(time)
        .assured("a moment from now is a representable instant")
}

/// The rows of `page`, each with the branch whose run it stands in.
fn rows_of(page: &StateTablePage) -> Vec<PlacedRow> {
    let mut rows = Vec::new();
    let Some(batch) = page.batches.first() else {
        let empty = page.runs.iter().all(|run| run.rows == 0);
        assert!(empty, "a page without a batch has no rows");
        return rows;
    };
    let sequences = batch.column(0).as_primitive::<UInt64Type>().values();
    let readings = batch.column(1).as_primitive::<Int64Type>().values();
    let notes = batch.column(2).as_string::<i32>();
    for run in &page.runs {
        for _ in 0..run.rows {
            let index = rows.len();
            rows.push(PlacedRow {
                tenant: tenant_of(run.branch.as_ref()),
                row: ListedRow {
                    sequence: sequences[index],
                    reading: readings[index],
                    width: notes.value(index).len(),
                },
            });
        }
    }
    assert_eq!(rows.len(), batch.num_rows(), "every row stands in a run");
    assert_eq!(
        page.positions,
        StateTableRowPositions::Sequences(sequences.to_vec()),
        "the page says where each of its rows stands"
    );
    rows
}

fn rows_of_all(pages: &[StateTablePage]) -> Vec<PlacedRow> {
    pages.iter().flat_map(rows_of).collect()
}

/// The branches `page` names, in its order, which is that of their keys.
fn named_branches(page: &StateTablePage) -> Vec<String> {
    let runs = page.runs.iter();
    let named = runs
        .map(|run| tenant_of(run.branch.as_ref()))
        .collect::<Vec<_>>();
    assert!(
        named.is_sorted_by(|earlier, later| earlier < later),
        "a page names each branch once, in key order: {named:?}"
    );
    if let StateTableReach::Branch(reached) = &page.reached
        && let Some(last) = page.runs.last()
    {
        let last = last
            .branch
            .as_ref()
            .and_then(|key| tenant_order().position(key));
        assert!(
            last <= reached.branch,
            "a page names no branch beyond how far it came"
        );
    }
    named
}

/// Rows come in the order of their branches' keys. A page goes on with the row behind the last one
/// an earlier page examined, also in the middle of a branch.
#[nervix_primitives::test]
async fn pages_go_on_from_row_to_row_in_the_order_of_the_keys() {
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        ["gamma", "beta", "acme"],
    );
    let state = ListedRows::of(
        1,
        [
            Begun {
                tenant: "gamma",
                rows: 2,
            },
            Begun {
                tenant: "acme",
                rows: 3,
            },
        ],
    );
    let table = node.section(ProcessorStateSection::Rows);
    let mut read = node.read(&table, &layout(&columns()));
    read.bounds.rows = nonzero!(2_usize);

    let pages = state.pages(&node, read).await;
    let lengths = pages
        .iter()
        .map(|page| rows_of(page).len())
        .collect::<Vec<_>>();
    assert_eq!(lengths, [2, 2, 1]);
    assert_eq!(rows_of_all(&pages), state.rows());
    assert_eq!(
        state.opened_tenants(),
        ["acme", "acme", "beta", "gamma", "gamma"]
    );
}

/// State without branches is one run of rows that no key names.
#[nervix_primitives::test]
async fn unparametrized_rows_go_on_from_page_to_page() {
    let node = TableNode::unparametrized(Runtime::default(), ModelKind::WindowProcessor, "totals");
    let state = ListedRows::of(
        1,
        [Begun {
            tenant: "",
            rows: 5,
        }],
    );
    let table = node.section(ProcessorStateSection::Rows);
    let mut read = node.read(&table, &layout(&columns()));
    read.bounds.rows = nonzero!(2_usize);

    let pages = state.pages(&node, read).await;
    assert_eq!(rows_of_all(&pages), state.rows());
    assert!(
        pages
            .iter()
            .flat_map(|page| &page.runs)
            .all(|run| run.branch.is_none())
    );

    // A read that has examined all of it finds nothing more.
    let mut read = node.read(&table, &layout(&columns()));
    read.after = Some(StateTableBranchPosition {
        branch: None,
        rows: StateTableBranchRows::All,
    });
    let pages = state.pages(&node, read).await;
    assert!(rows_of_all(&pages).is_empty());
}

/// A reader that keeps one of several copies of each branch has to know every branch this unit
/// holds, also one without a row the condition selects. It learns of none that the page has not
/// examined.
#[nervix_primitives::test]
async fn a_page_names_the_branches_it_examined_and_no_other() {
    let tenants = ["a", "b", "c", "d", "e"];
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        tenants.into_iter().chain(["never kept"]),
    );
    let state = ListedRows::of(1, tenants.map(|tenant| Begun { tenant, rows: 1 }));
    let table = node.section(ProcessorStateSection::Rows);

    // The condition is asked about more rows with each answer, so it judges rows of branches the
    // page then has no room for.
    let mut read = node.read(&table, &layout(&columns()));
    read.names_every_branch = true;
    read.condition = Some(node.condition("state.reading >= 0", &columns()));
    read.bounds.rows = nonzero!(2_usize);
    let pages = state.pages(&node, read).await;
    assert_eq!(rows_of_all(&pages), state.rows());
    assert!(pages.len() > 1, "five rows take more than one page of two");
    let mut named = Vec::new();
    for page in &pages {
        named.extend(named_branches(page));
    }
    assert_eq!(named, tenants);

    let mut read = node.read(&table, &layout(&columns()));
    read.names_every_branch = true;
    read.condition = Some(node.condition("state.reading = 2", &columns()));
    let pages = state.pages(&node, read).await;
    let [page] = pages.as_slice() else {
        panic!("a page with room for everything is the only one");
    };
    assert_eq!(named_branches(page), tenants);
    assert_eq!(rows_of(page), [state.rows()[2].clone()]);

    // Without that, a page names the branches of its rows alone.
    let mut read = node.read(&table, &layout(&columns()));
    read.condition = Some(node.condition("state.reading = 2", &columns()));
    let pages = state.pages(&node, read).await;
    assert_eq!(named_branches(&pages[0]), ["c"]);
}

/// A reader that compares copies keeps the names of every page until it has the pages of all units,
/// however few rows its condition selects. One message names the branches of a page for another
/// node, and a page that stays on its node names no more than that either. It names its first branch
/// in any case, or the read would never come past it.
#[nervix_primitives::test]
async fn a_page_names_no_more_branches_than_one_message_holds() {
    let message = PoolClass::Bulk.payload_limit(&executor());
    let message = usize::try_from(message).assured("a message fits this node's memory");
    let longest = "a".repeat(message);
    // One message holds the names of two of these, but not of three.
    let [second, third, fourth] = ["b", "c", "d"].map(|name| name.repeat(message / 3));
    let tenants = [&longest, &second, &third, &fourth].map(String::as_str);
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        tenants,
    );
    let state = ListedRows::of(1, tenants.map(|tenant| Begun { tenant, rows: 1 }));
    let table = node.section(ProcessorStateSection::Rows);
    let mut read = node.read(&table, &layout(&columns()));
    read.names_every_branch = true;
    read.condition = Some(node.condition("state.reading < 0", &columns()));
    // The rows a page may take have nothing to do with it.
    read.bounds.bytes = 1;

    let pages = state.pages(&node, read).await;
    assert!(rows_of_all(&pages).is_empty());
    let mut named = Vec::new();
    for page in &pages {
        let names = named_branches(page).into_iter();
        // The first letter tells these names apart.
        named.push(names.map(|name| name[..1].to_owned()).collect::<Vec<_>>());
    }
    assert_eq!(named, [vec!["a"], vec!["b", "c"], vec!["d"]]);
}

/// A page takes no row that would bring its rows past their bytes. A row that is longer than that
/// on its own would never be returned, so the read says so.
#[nervix_primitives::test]
async fn a_page_ends_before_the_row_that_does_not_fit_its_bytes() {
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        ["acme", "beta"],
    );
    let state = ListedRows::of(
        84,
        [
            Begun {
                tenant: "acme",
                rows: 3,
            },
            Begun {
                tenant: "beta",
                rows: 1,
            },
        ],
    );
    let table = node.section(ProcessorStateSection::Rows);
    let row = 100;
    assert_eq!(
        state
            .bytes(&state.rows()[0].row)
            .assured("a row has a length"),
        row
    );

    let mut read = node.read(&table, &layout(&columns()));
    read.bounds.bytes = 2 * row + 99;
    let pages = state.pages(&node, read).await;
    let lengths = pages.iter().map(|page| rows_of(page).len());
    assert_eq!(lengths.collect::<Vec<_>>(), [2, 2]);
    assert_eq!(rows_of_all(&pages), state.rows());

    let mut read = node.read(&table, &layout(&columns()));
    read.bounds.bytes = row - 1;
    let refused = state.page(&node, &executor(), &read).await.err();
    let refused = refused.assured("no page holds the row");
    assert!(matches!(
        refused.current_context(),
        ProcessorStatePageError::TooLarge
    ));
}

/// A page whose time is over ends as soon as it has something to answer with, so a read under any
/// time limit comes to the end.
#[nervix_primitives::test]
async fn a_page_out_of_time_still_comes_further_than_the_one_before_it() {
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        ["acme", "beta", "gamma"],
    );
    let state = ListedRows::of(
        1,
        ["acme", "beta", "gamma"].map(|tenant| Begun { tenant, rows: 2 }),
    );
    let table = node.section(ProcessorStateSection::Rows);
    let last = state.rows().len() - 1;
    for condition in [None, Some(format!("state.reading = {last}"))] {
        let mut read = node.read(&table, &layout(&columns()));
        if let Some(condition) = &condition {
            read.condition = Some(node.condition(condition, &columns()));
        }
        read.deadline = Instant::now();
        let pages = state.pages(&node, read).await;
        assert!(pages.len() > 1, "a page out of time does not go on");
        let returned = rows_of_all(&pages);
        match condition {
            None => assert_eq!(returned, state.rows()),
            Some(_) => {
                assert_eq!(returned, [state.rows()[last].clone()]);
                assert!(
                    rows_of(&pages[0]).is_empty(),
                    "a page that selected nothing yet still says how far it came"
                );
            }
        }
    }
}

/// A page takes what it needs for its first branch. Once it has something to answer with, it goes
/// without what does not fit.
#[nervix_primitives::test]
async fn only_the_first_branch_of_a_page_gets_all_it_needs() {
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        ["acme", "beta", "gamma"],
    );
    let state = ListedRows::of(1, ["beta", "gamma"].map(|tenant| Begun { tenant, rows: 1 }));
    let table = node.section(ProcessorStateSection::Rows);
    state
        .pages(&node, node.read(&table, &layout(&columns())))
        .await;

    let opened = state.take_opened();
    // That the unit keeps nothing of `acme` is already something to answer with.
    assert_eq!(
        opened
            .iter()
            .map(|branch| branch.charging)
            .collect::<Vec<_>>(),
        [Charging::Required, Charging::Optional, Charging::Optional]
    );
}

/// A page can come to a branch that keeps millions of rows it only goes past. With a row to answer
/// with it ends among them when its time is over. The next page has nothing to answer with, so it
/// goes past all of them, though its time is over before it begins.
#[nervix_primitives::test]
async fn a_page_out_of_time_ends_among_the_rows_it_goes_past() {
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        ["acme", "beta"],
    );
    let state = ListedRows::of(1, ["acme", "beta"].map(|tenant| Begun { tenant, rows: 1 }));
    let table = node.section(ProcessorStateSection::Rows);
    for names_every_branch in [false, true] {
        state.pass_before("beta", usize::MAX);
        let mut read = node.read(&table, &layout(&columns()));
        read.names_every_branch = names_every_branch;
        read.deadline = soon(Duration::from_millis(50));
        let page = timeout(PATIENCE, state.page(&node, &executor(), &read))
            .await
            .assured("a page with something to answer with looks at the clock")
            .assured("a page with room for its first row is read");
        assert_eq!(rows_of(&page), state.rows()[..1]);
        assert_eq!(named_branches(&page), ["acme"]);

        let StateTableReach::Branch(reached) = page.reached else {
            panic!("the page leaves a branch behind it");
        };
        state.pass_before("beta", 3);
        read.after = Some(reached);
        read.deadline = Instant::now();
        let page = state
            .page(&node, &executor(), &read)
            .await
            .assured("a page with room for its first row is read");
        assert_eq!(rows_of(&page), state.rows()[1..]);
    }
}

/// The task of a branch may not answer for long. A page that has nothing else yet waits for it,
/// and its owner gives it up. A page that has something to answer with ends with that.
#[nervix_primitives::test]
async fn a_branch_that_does_not_answer_costs_a_page_only_its_time() {
    const LIMIT: Duration = Duration::from_millis(50);
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        ["acme", "beta"],
    );
    let state = ListedRows::of(1, ["acme", "beta"].map(|tenant| Begun { tenant, rows: 1 }));
    let table = node.section(ProcessorStateSection::Rows);

    state.state.lock().silent = Some("acme");
    let mut read = node.read(&table, &layout(&columns()));
    read.deadline = soon(LIMIT);
    assert!(state.owned_page(&node, &read, LIMIT).await.is_none());

    state.state.lock().silent = Some("beta");
    read.deadline = soon(LIMIT);
    let page = state.owned_page(&node, &read, LIMIT).await;
    let page = page.assured("the page has a row of the first branch");
    assert_eq!(rows_of(&page), state.rows()[..1]);
}

/// A condition on the key alone is asked before a branch is opened, and a seek comes to no branch
/// but those its keys select.
#[nervix_primitives::test]
async fn a_read_opens_only_the_branches_its_keys_select() {
    let tenants = ["a", "ab", "acme", "b", "beta"];
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        tenants,
    );
    let state = ListedRows::of(1, tenants.map(|tenant| Begun { tenant, rows: 1 }));
    let table = node.section(ProcessorStateSection::Rows);

    let mut read = node.read(&table, &layout(&columns()));
    read.condition = Some(node.condition("starts_with(branch.tenant, 'a')", &columns()));
    let pages = state.pages(&node, read).await;
    assert_eq!(state.examined(), 5);
    assert_eq!(state.opened_tenants(), ["a", "ab", "acme"]);
    assert_eq!(rows_of_all(&pages), state.rows()[..3]);

    let mut read = node.read(&table, &layout(&columns()));
    read.seek.fixed = vec![RuntimeValue::String("acme".to_owned())];
    let pages = state.pages(&node, read).await;
    assert_eq!(state.examined(), 1);
    assert_eq!(state.opened_tenants(), ["acme"]);
    assert_eq!(rows_of_all(&pages), state.rows()[2..3]);

    let mut read = node.read(&table, &layout(&columns()));
    read.seek.lower = Bound::Excluded(RuntimeValue::String("a".to_owned()));
    read.seek.upper = Bound::Included(RuntimeValue::String("b".to_owned()));
    let pages = state.pages(&node, read).await;
    assert_eq!(state.examined(), 3);
    assert_eq!(state.opened_tenants(), ["ab", "acme", "b"]);
    assert_eq!(rows_of_all(&pages), state.rows()[1..4]);

    // The least key another source of the same rows came to ends the walk as well.
    let mut read = node.read(&table, &layout(&columns()));
    read.until = tenant_order().position(&tenant("ab"));
    let pages = state.pages(&node, read).await;
    assert_eq!(state.examined(), 2);
    assert_eq!(state.opened_tenants(), ["a", "ab"]);
    assert_eq!(rows_of_all(&pages), state.rows()[..2]);
}

/// A page waits only for the memory of its first row. It ends where the memory for a later one is
/// missing, and the rest follows.
#[nervix_primitives::test]
async fn a_page_ends_where_its_memory_does_and_the_rest_follows() {
    const WIDTH: usize = 64 * 1024;
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        ["acme", "beta"],
    );
    let state = ListedRows::of(
        WIDTH,
        [
            Begun {
                tenant: "acme",
                rows: 3,
            },
            Begun {
                tenant: "beta",
                rows: 4,
            },
        ],
    );
    let table = node.section(ProcessorStateSection::Rows);
    let executor = executor();
    let room = page_memory::slots::<u8>(3 * WIDTH).assured("three rows have a length");
    let free = executor.memory(MemoryClass::Bulk).available_bytes();
    let taken = free
        .checked_sub(room)
        .assured("the bulk class holds more than three rows");
    let _held = executor
        .try_reserve(MemoryClass::Bulk, taken)
        .assured("the class is idle");

    for initial in [1, room] {
        let read = node.read(&table, &layout(&columns()));
        let pages = read_to_end(read, async |read| {
            let mut page = executor
                .within_allowance(MemoryClass::Bulk, initial, |share| {
                    let state = &state;
                    let node = &node;
                    async move { state.page(node, &share, read).await }
                })
                .await
                .assured("a share within the class is granted")
                .assured("a page with room for its first row is read");
            // The reader wrote the page's rows, and gives its memory back before the next one.
            page.memory = None;
            page
        })
        .await;
        assert_eq!(rows_of_all(&pages), state.rows());
        for page in &pages {
            let rows = rows_of(page).len();
            assert!(
                (1..=2).contains(&rows),
                "a page has the rows its memory holds beside their gathering, not {rows}"
            );
        }
    }
}

/// A page for another node sets its reply aside while it takes its rows, and ends where the reader
/// takes no more. A first row longer than what the reader prefers still travels alone.
#[nervix_primitives::test]
async fn a_page_for_another_node_sets_aside_the_reply_it_travels_as() {
    const WIDTH: usize = 1_000;
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        ["acme"],
    );
    let state = ListedRows::of(
        WIDTH,
        [Begun {
            tenant: "acme",
            rows: 5,
        }],
    );
    let table = node.section(ProcessorStateSection::Rows);
    let executor = executor();
    let framing = RuntimeRecordBatch::snapshot_section_framing(&layout(&columns()))
        .assured("the columns of the table are ones a page carries");
    let row = state
        .bytes(&state.rows()[0].row)
        .assured("a row has a length")
        + framing.row;
    let framing = framing.section;
    let preferences = [
        // One row is what every page takes.
        (0, 1),
        (framing + 2 * row, 2),
        (framing + 3 * row - 1, 2),
        (u64::from(u32::MAX), 5),
    ];
    for (preferred, rows) in preferences {
        let preferred = u32::try_from(preferred).assured("the test names lengths a request holds");
        let reply = RemoteStateTableReply::new(preferred, u32::MAX);
        let mut read = node.read(&table, &layout(&columns()));
        read.bounds.reply = StateTableReply::Remote(reply);
        let mut page = state
            .page(&node, &executor, &read)
            .await
            .assured("an idle node has room for a page");
        assert_eq!(rows_of(&page).len(), rows);
        let reply = page
            .memory
            .as_mut()
            .and_then(StateTablePageMemory::take_reply)
            .assured("a page for another node keeps what its reply takes");
        let rows = u64::try_from(rows).assured("a handful of rows is counted in 64 bits");
        assert_eq!(reply.framing, framing);
        assert_eq!(reply.bodies.bytes(), framing + rows * row);
    }
}

/// A position names a row of one kind. One of another kind can come from no page of this table.
#[nervix_primitives::test]
async fn a_position_of_another_kind_of_row_is_refused() {
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::WindowProcessor,
        "totals",
        ["acme"],
    );
    let state = ListedRows::of(
        1,
        [Begun {
            tenant: "acme",
            rows: 1,
        }],
    );
    let table = node.section(ProcessorStateSection::Rows);
    let mut read = node.read(&table, &layout(&columns()));
    read.after = Some(StateTableBranchPosition {
        branch: tenant_order().position(&tenant("acme")),
        rows: StateTableBranchRows::Through(StateTableRowPosition::Accumulator(0)),
    });
    let refused = state.page(&node, &executor(), &read).await.err();
    let refused = refused.assured("no row of the table has the position");
    assert!(matches!(
        refused.current_context(),
        ProcessorStatePageError::Position
    ));
}

/// The branches of the property below, in no order the table has.
const TENANTS: [&str; 6] = ["b", "a b", "é", "acme", "a", "ab"];

/// A condition as a statement writes it, and the rows it selects.
struct Asked {
    condition: &'static str,
    selects: fn(&PlacedRow) -> bool,
}

const ASKED: [Asked; 3] = [
    Asked {
        condition: "state.reading >= 6",
        selects: |placed| placed.row.reading >= 6,
    },
    Asked {
        condition: "branch.tenant >= 'ab'",
        selects: |placed| placed.tenant.as_str() >= "ab",
    },
    Asked {
        condition: "branch.tenant = 'b' OR state.reading < 4",
        selects: |placed| placed.tenant == "b" || placed.row.reading < 4,
    },
];

fn drawn_change(entropy: &mut Entropy<'_>) -> Option<Change> {
    let kind = entropy.up_to(4);
    let tenant = entropy.pick(TENANTS);
    match kind {
        0 => None,
        1 | 2 => Some(Change::Admit {
            tenant,
            width: entropy.count(3),
        }),
        3 => Some(Change::Forget { tenant }),
        _ => Some(Change::End { tenant }),
    }
}

/// A row that is there for a whole read arrives exactly once, in its place, however the branches
/// change between the read's pages and while one is read. Nothing arrives that never was.
#[test]
fn bolero_a_row_that_lasts_through_a_read_arrives_once_in_its_place() {
    bolero::check!()
        .with_iterations(512)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            nervix_primitives::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .assured("the property's runtime opens")
                .block_on(read_a_changing_state(arbitrary.entropy()));
        });
}

async fn read_a_changing_state(entropy: &mut Entropy<'_>) {
    let node = TableNode::of_tenants(Runtime::default(), ModelKind::WindowProcessor, "totals", []);
    let state = ListedRows::of(0, []);
    for tenant in TENANTS {
        for _ in 0..entropy.count(4) {
            let width = entropy.count(3);
            state.state.lock().apply(Change::Admit { tenant, width });
        }
    }
    let at_first = state.rows();
    let asked = ASKED.get(entropy.count(ASKED.len()));
    let selects = |placed: &PlacedRow| asked.is_none_or(|asked| (asked.selects)(placed));
    let names_every_branch = entropy.flag();
    let table = node.section(ProcessorStateSection::Rows);
    let layout = layout(&columns());
    let executor = executor();

    let mut after = None;
    let mut returned = Vec::<PlacedRow>::new();
    for version in 2.. {
        nervix_primitives::task::consume_budget().await;
        let tenants = {
            let mut state = state.state.lock();
            for _ in 0..entropy.count(2) {
                if let Some(change) = drawn_change(entropy) {
                    state.apply(change);
                }
            }
            for _ in 0..entropy.count(3) {
                if let Some(change) = drawn_change(entropy) {
                    state.changes.push_back(change);
                }
            }
            state.branches.keys().cloned().collect::<Vec<_>>()
        };
        node.partition()
            .replace(version, tenants.iter().map(|name| (tenant(name), 1)));

        let mut read = node.read(&table, &layout);
        read.after = after.take();
        read.names_every_branch = names_every_branch;
        read.condition = asked.map(|asked| node.condition(asked.condition, &columns()));
        read.bounds.rows = NonZeroUsize::new(entropy.positive_count(nonzero!(4_usize)))
            .assured("a positive count is not zero");
        read.bounds.bytes = entropy.pick([19, 40, u64::MAX]);
        if entropy.flag() {
            read.deadline = Instant::now();
        }
        let page = state
            .page(&node, &executor, &read)
            .await
            .assured("every page has room for its first row");
        named_branches(&page);
        returned.extend(rows_of(&page));
        match page.reached {
            StateTableReach::End => break,
            StateTableReach::Branch(reached) => {
                if let Some(earlier) = &read.after {
                    assert!(reached.follows(earlier), "every page comes further");
                }
                after = Some(reached);
            }
        }
    }

    assert!(
        returned.is_sorted_by(PlacedRow::precedes),
        "the rows of a read stand in the order of the table: {returned:?}"
    );
    {
        let state = state.state.lock();
        for placed in &returned {
            let index = usize::try_from(placed.row.reading).assured("a reading is an index");
            assert_eq!(state.admitted.get(index), Some(placed), "the row was there");
            assert!(selects(placed), "the condition selects {placed:?}");
        }
    }
    let arrived = returned
        .iter()
        .map(|placed| placed.row.reading)
        .collect::<BTreeSet<_>>();
    let at_last = state
        .rows()
        .into_iter()
        .map(|placed| placed.row.reading)
        .collect::<BTreeSet<_>>();
    for placed in &at_first {
        let lasted = at_last.contains(&placed.row.reading);
        if lasted && selects(placed) {
            assert!(
                arrived.contains(&placed.row.reading),
                "{placed:?} was there for the whole read"
            );
        }
    }
}
