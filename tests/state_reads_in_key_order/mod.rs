//! State tables read reply by reply, compared by the values of their typed cells.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Reading state tables to their end in small replies, the records that arrive between
//!   two replies, and the checks that rows follow partition, key and row order and that a row which
//!   lasted was returned once.
//! - **Depends on.** The scenario world, native clients and typed state tables.
//! - **Must not know.** What a continuation holds, branch tables or how an owner walks its branches.

use std::{
    collections::{BTreeSet, VecDeque},
    time::Duration,
};

use cucumber::{gherkin::Step, given, then};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{Client, CommandOutcome};
use nervix_client_wire::{
    CellView, StateInspection, StateInspectionResult, StateTableColumnScope, StateTablePage,
};
use nervix_models::{ParseAsType, parse_duration_text};
use nervix_primitives::time::{Instant, sleep, timeout};
use serde_json::Value;

use crate::{
    ScenarioWorld, docstring, expand_placeholders,
    materialized_state_inspection::table_cell_json,
    processor_state_inspection::{complete_rows, node_reader},
};

mod examined;
mod held_pages;
mod held_up;

/// How long a scenario waits for one reply of a state read. A node ends its reply at its own time
/// limit, which is seconds in these scenarios, so a reply that takes longer never comes.
const REPLY_BOUND: Duration = Duration::from_secs(120);

/// What the scenario keeps between the steps that read state.
#[derive(Debug, Default)]
pub(crate) struct Observations {
    /// Records that are ready to arrive while state is read.
    arrivals: Option<Arrivals>,
    /// Reads whose reply ended where the read began.
    held_up: Vec<held_up::HeldUpRead>,
}

/// Records that arrive line by line at one HTTP host of a node.
#[derive(Debug)]
struct Arrivals {
    node: String,
    host: String,
    lines: VecDeque<Vec<ArrivingPayload>>,
}

#[derive(Debug)]
struct ArrivingPayload {
    path: String,
    payload: String,
}

/// A cell by the value its type sorts it by.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum CellValue {
    Number(i128),
    Text(String),
}

impl CellValue {
    fn of(cell: CellView<'_>, ty: &ParseAsType) -> Self {
        match cell {
            CellView::U32(value) => Self::Number(value.into()),
            CellView::U64(value) => Self::Number(value.into()),
            CellView::I64(value) => Self::Number(value.into()),
            CellView::Datetime(value) => Self::Number(value.unix_nanos().into()),
            CellView::String(value) => Self::Text(value.to_owned()),
            CellView::Decimal(_) => {
                let Value::String(text) = table_cell_json(cell, ty) else {
                    panic!("a decimal cell is written as its canonical text");
                };
                // Every decimal of a column writes the same digits after its point, so the numbers
                // sort as they do without it.
                Self::Number(
                    text.replace('.', "")
                        .parse()
                        .assured("a decimal's digits form an integer"),
                )
            }
            other => panic!("the scenario orders rows by numbers, times and texts, got {other:?}"),
        }
    }
}

/// Where a read returned a row: its partition, the values of its branch's key in the order the key
/// declares its fields, and the values its table orders the rows of a branch by.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RowPosition {
    partition: u32,
    branch: Vec<CellValue>,
    row: Vec<CellValue>,
}

/// What tells a row from every other row of its table for as long as it exists. A branch that keeps
/// one row needs no name for it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RowIdentity {
    partition: u32,
    branch: Vec<CellValue>,
    name: Option<CellValue>,
}

#[derive(Debug, Clone)]
struct ReturnedRow {
    position: RowPosition,
    identity: RowIdentity,
}

/// One state table a scenario reads to its end.
#[derive(Debug)]
struct ReadTable {
    /// The table as a statement names it, such as `DEDUPLICATOR seen STATE keys`.
    table: String,
    /// The state column that names a row among the rows of its branch, or `None` where a branch
    /// keeps one row.
    row_name: Option<String>,
    /// The state columns the rows of one branch follow.
    row_order: Vec<String>,
}

/// Everything one reply returned of a table that fits in it.
struct WholeTable {
    rows: Vec<ReturnedRow>,
    /// Every cell of every row, which shows any change of the state.
    contents: Vec<String>,
}

impl WholeTable {
    fn identities(&self) -> BTreeSet<RowIdentity> {
        self.rows.iter().map(|row| row.identity.clone()).collect()
    }
}

fn state_column(page: &StateTablePage, name: &str) -> usize {
    page.columns
        .iter()
        .position(|column| {
            column.scope == StateTableColumnScope::State && column.field.name.as_str() == name
        })
        .unwrap_or_else(|| panic!("table {} has no column state.{name}", page.table))
}

impl ReadTable {
    /// Every table of the step, whose header names the table, the column that names its rows and
    /// the columns they follow, separated by commas.
    fn listed(world: &ScenarioWorld, step: &Step) -> Vec<Self> {
        let listed = step
            .table
            .as_ref()
            .assured("the step lists its state tables");
        let mut rows = listed.rows.iter();
        assert_eq!(
            rows.next()
                .assured("the table names its columns")
                .as_slice(),
            ["state table", "row", "follows"]
        );
        let mut tables = Vec::new();
        for row in rows {
            let [table, name, order] = row.as_slice() else {
                panic!("each line names a state table, its row column and its row order");
            };
            tables.push(Self {
                table: expand_placeholders(world, table),
                row_name: if name.is_empty() {
                    None
                } else {
                    Some(name.clone())
                },
                row_order: order
                    .split(',')
                    .map(str::trim)
                    .filter(|column| !column.is_empty())
                    .map(str::to_owned)
                    .collect(),
            });
        }
        tables
    }

    fn rows(&self, page: &StateTablePage) -> Vec<ReturnedRow> {
        let mut partition_column = None;
        let mut branch_columns = Vec::new();
        for (index, column) in page.columns.iter().enumerate() {
            match column.scope {
                StateTableColumnScope::Partition => partition_column = Some(index),
                StateTableColumnScope::Branch => branch_columns.push(index),
                StateTableColumnScope::State
                | StateTableColumnScope::OrderingKey
                | StateTableColumnScope::CorrelationKey => {}
            }
        }
        let partition_column = partition_column.assured("the scenario reads parametrized tables");
        let name_column = self
            .row_name
            .as_deref()
            .map(|name| state_column(page, name));
        let order_columns: Vec<usize> = self
            .row_order
            .iter()
            .map(|name| state_column(page, name))
            .collect();
        let mut rows = Vec::new();
        for frame in &page.frames {
            for row in frame.batch().rows() {
                let value = |index: usize| {
                    CellValue::of(
                        row.get(index).assured("every column has a cell"),
                        &page.columns[index].field.ty,
                    )
                };
                let partition = match row.get(partition_column) {
                    Some(CellView::U32(partition)) => partition,
                    other => panic!("the partition column is U32, got {other:?}"),
                };
                let branch: Vec<CellValue> = branch_columns.iter().copied().map(value).collect();
                rows.push(ReturnedRow {
                    position: RowPosition {
                        partition,
                        branch: branch.clone(),
                        row: order_columns.iter().copied().map(value).collect(),
                    },
                    identity: RowIdentity {
                        partition,
                        branch,
                        name: name_column.map(value),
                    },
                });
            }
        }
        rows
    }

    /// The table as it is now, read whole in one reply.
    async fn whole(&self, client: &Client) -> WholeTable {
        let state = state_read(client, format!("SHOW {} FORMAT JSON;", self.table)).await;
        let page = state_table(&state);
        assert!(
            page.continuation.is_none(),
            "one reply holds the whole table {}",
            self.table
        );
        WholeTable {
            rows: self.rows(page),
            contents: complete_rows(&state),
        }
    }
}

/// The one reply to `statement`, which reads state.
pub(crate) async fn reply(client: &Client, statement: &str) -> CommandOutcome {
    match timeout(REPLY_BOUND, client.execute(statement.to_owned())).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(error)) => panic!("the read completes: {statement}: {error}"),
        Err(_) => panic!("no reply came within {REPLY_BOUND:?} to {statement}"),
    }
}

/// What a statement that reads state returned. Every reply of a read must be answered: a refusal
/// fails the scenario with its reason.
async fn state_read(client: &Client, statement: String) -> StateInspection {
    let outcome = reply(client, &statement).await;
    assert!(
        outcome.succeeded(),
        "the read is answered: {statement}: {}",
        outcome.message
    );
    *outcome.state.assured("a state read returns typed state")
}

fn state_table(state: &StateInspection) -> &StateTablePage {
    match &state.result {
        StateInspectionResult::Table(page) => page,
        other => panic!("the read returns a state table, got {other:?}"),
    }
}

fn after_clause(token: Option<&str>) -> String {
    match token {
        Some(token) => format!(" AFTER '{}'", token.replace('\'', "''")),
        None => String::new(),
    }
}

/// How far the read of one table has come.
#[derive(Debug)]
enum Progress {
    Starts,
    GoesOn(String),
    Ended,
}

/// The read of one table, reply by reply.
struct TableRead {
    table: ReadTable,
    /// The rows the table held before the first reply.
    before: BTreeSet<RowIdentity>,
    /// The table as it was when the last reply was given.
    current: Vec<String>,
    rows: Vec<ReturnedRow>,
    replies: usize,
    progress: Progress,
}

impl TableRead {
    async fn begin(table: ReadTable, client: &Client) -> Self {
        let whole = table.whole(client).await;
        Self {
            before: whole.identities(),
            current: whole.contents,
            rows: Vec::new(),
            replies: 0,
            progress: Progress::Starts,
            table,
        }
    }

    fn has_ended(&self) -> bool {
        matches!(self.progress, Progress::Ended)
    }

    /// Asks for the next reply of `limit` rows.
    async fn go_on(&mut self, client: &Client, limit: usize) {
        let after = match &self.progress {
            Progress::Starts => after_clause(None),
            Progress::GoesOn(token) => after_clause(Some(token)),
            Progress::Ended => return,
        };
        let state = state_read(
            client,
            format!(
                "SHOW {} LIMIT {limit}{after} FORMAT JSON;",
                self.table.table
            ),
        )
        .await;
        let page = state_table(&state);
        let rows = self.table.rows(page);
        assert!(rows.len() <= limit, "a reply holds at most {limit} rows");
        self.rows.extend(rows);
        self.replies = self
            .replies
            .checked_add(1)
            .assured("the scenario's rows bound its replies");
        self.progress = match &page.continuation {
            Some(token) => Progress::GoesOn(token.clone()),
            None => Progress::Ended,
        };
    }

    /// Waits until the table is no longer what it was when the last reply was given.
    async fn wait_for_a_change(&mut self, client: &Client, deadline: Instant) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let now = self.table.whole(client).await.contents;
            if now != self.current {
                self.current = now;
                return;
            }
            assert!(
                Instant::now() < deadline,
                "a record that arrived changes {}, which still holds {now:?}",
                self.table.table
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Requires the replies to have returned the rows in order, every row at most once, and every
    /// row the table held from before the first reply until now exactly once.
    async fn assert_complete(&self, client: &Client) -> RowChanges {
        let table = &self.table.table;
        assert!(
            self.replies > 1,
            "{table} needs more than one reply, got its rows in one"
        );
        for pair in self.rows.windows(2) {
            assert!(
                pair[0].position <= pair[1].position,
                "{table} returns its rows by partition, key and row order, got {:?} before {:?}",
                pair[0].position,
                pair[1].position
            );
        }
        let mut returned = BTreeSet::new();
        for row in &self.rows {
            assert!(
                returned.insert(&row.identity),
                "{table} returned {:?} twice",
                row.identity
            );
        }
        let after = self.table.whole(client).await.identities();
        for lasted in self.before.intersection(&after) {
            assert!(
                returned.contains(lasted),
                "{table} held {lasted:?} during the whole read and never returned it: {:?}",
                self.rows
            );
        }
        RowChanges {
            added: after.difference(&self.before).count(),
            removed: self.before.difference(&after).count(),
        }
    }
}

/// How the rows of a table changed while it was read.
#[derive(Debug, PartialEq, Eq)]
struct RowChanges {
    added: usize,
    removed: usize,
}

/// Remembers records that arrive later, one line before each further reply of a state read. The
/// header names the HTTP path each column's payload is posted to, and an empty cell posts nothing.
#[given(expr = "these records are ready to arrive at node {string} for host {string}")]
fn records_ready_to_arrive(
    world: &mut ScenarioWorld,
    node: String,
    host: String,
    #[step] step: &Step,
) {
    let table = step.table.as_ref().assured("the step lists its records");
    let mut rows = table.rows.iter();
    let paths = rows.next().assured("the table names its HTTP paths");
    let mut lines = VecDeque::new();
    for row in rows {
        let mut line = Vec::new();
        for (path, payload) in paths.iter().zip(row) {
            if !payload.is_empty() {
                line.push(ArrivingPayload {
                    path: path.clone(),
                    payload: expand_placeholders(world, payload),
                });
            }
        }
        lines.push_back(line);
    }
    world.state_read_observations.arrivals = Some(Arrivals {
        node: expand_placeholders(world, &node),
        host: expand_placeholders(world, &host),
        lines,
    });
}

/// Posts the next line of records the scenario has ready.
async fn next_records_arrive(world: &mut ScenarioWorld) {
    let arrivals = world
        .state_read_observations
        .arrivals
        .as_mut()
        .assured("the scenario made its arriving records ready");
    let line = arrivals
        .lines
        .pop_front()
        .assured("the scenario lists a line of records for every reply of its reads");
    let node = arrivals.node.clone();
    let host = arrivals.host.clone();
    for arriving in line {
        world
            .cluster()
            .publish_http(&node, &host, &arriving.path, &arriving.payload)
            .await
            .assured("the scenario node accepts its HTTP intake");
    }
}

/// The client that asks for the reply after `replies` earlier ones, so consecutive replies come
/// through the cluster's nodes in turn.
async fn client_of_reply(world: &mut ScenarioWorld, replies: usize) -> Client {
    let nodes = world.cluster().node_ids();
    let node = nodes[replies % nodes.len()].clone();
    client_of(world, &node).await
}

/// The client that reads from `node`.
async fn client_of(world: &mut ScenarioWorld, node: &str) -> Client {
    let name = node_reader(world, node).await;
    world
        .transaction_clients
        .get(&name)
        .assured("the node's reader is connected")
        .clone()
}

/// Reads every listed table to its end side by side. Before each further reply one more line of the
/// ready records arrives, and the next reply waits until it changed every table that is still being
/// read, so every continuation meets a state other than the one it was made in.
#[then(
    expr = "within {string} these state tables are read to their end in replies of {int} rows \
            through every node in turn, while a line of those records arrives before each further \
            reply"
)]
async fn read_while_records_arrive(
    world: &mut ScenarioWorld,
    within: String,
    limit: usize,
    #[step] step: &Step,
) {
    let deadline = deadline_in(&within);
    let mut client = client_of_reply(world, 0).await;
    let mut reads = Vec::new();
    for table in ReadTable::listed(world, step) {
        reads.push(TableRead::begin(table, &client).await);
    }
    let mut replies = 0_usize;
    loop {
        nervix_primitives::task::consume_budget().await;
        for read in &mut reads {
            read.go_on(&client, limit).await;
        }
        if reads.iter().all(TableRead::has_ended) {
            break;
        }
        replies = replies
            .checked_add(1)
            .assured("the scenario's rows bound its replies");
        client = client_of_reply(world, replies).await;
        next_records_arrive(world).await;
        for read in &mut reads {
            if !read.has_ended() {
                read.wait_for_a_change(&client, deadline).await;
            }
        }
    }
    let mut added = 0_usize;
    let mut removed = 0_usize;
    for read in &reads {
        let changes = read.assert_complete(&client).await;
        added = added
            .checked_add(changes.added)
            .assured("the scenario's records bound its rows");
        removed = removed
            .checked_add(changes.removed)
            .assured("the scenario's records bound its rows");
    }
    assert!(
        added > 0 && removed > 0,
        "rows came and went during the reads: {added} came, {removed} went"
    );
}

/// Reads every listed table to its end while its state stays as it is.
#[then(
    expr = "these state tables are read to their end in replies of {int} rows through every node \
            in turn"
)]
async fn read_to_the_end(world: &mut ScenarioWorld, limit: usize, #[step] step: &Step) {
    for table in ReadTable::listed(world, step) {
        let first = client_of_reply(world, 0).await;
        let mut read = TableRead::begin(table, &first).await;
        while !read.has_ended() {
            nervix_primitives::task::consume_budget().await;
            let client = client_of_reply(world, read.replies).await;
            read.go_on(&client, limit).await;
        }
        let changes = read.assert_complete(&first).await;
        assert_eq!(
            changes,
            RowChanges {
                added: 0,
                removed: 0,
            },
            "nothing changes the state while it is read"
        );
    }
}

/// Compares the branch of every row of the last read with the listed keys, in order.
#[then("the last state read returns the rows of these branches in this order")]
fn branches_in_order(world: &mut ScenarioWorld, #[step] step: &Step) {
    let expected = listed_branches(world, step);
    let state = world
        .last_client_outcome
        .as_ref()
        .assured("a native command completed")
        .state
        .as_deref()
        .assured("the command returned typed state");
    assert_eq!(branches_of_rows(state), expected);
}

/// The branch keys the step lists, one on each line.
fn listed_branches(world: &ScenarioWorld, step: &Step) -> Vec<Value> {
    expand_placeholders(world, docstring(step))
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).assured("each line is one branch key"))
        .collect()
}

/// The branch of every row a reply returned, in the order of its rows.
fn branches_of_rows(state: &StateInspection) -> Vec<Value> {
    let mut branches = Vec::new();
    for row in complete_rows(state) {
        let row: Value = serde_json::from_str(&row).assured("a displayed row is one JSON object");
        branches.push(row["branch"].clone());
    }
    branches
}

/// Reads the statement of the docstring to its end. Its condition is so slow that a reply reaches
/// its time limit before the only row that matches, which stands last, so a reply goes on without a
/// row and a later one returns it.
#[then(
    expr = "within {string} client {string} finds only the last row of this slow read, its {word} \
            {int}, after replies that ended at their time limit without a row"
)]
async fn slow_read_reaches_its_end(
    world: &mut ScenarioWorld,
    within: String,
    client: String,
    column: String,
    expected: i64,
    #[step] step: &Step,
) {
    let deadline = deadline_in(&within);
    let statement = expand_placeholders(world, docstring(step));
    let statement = statement.trim();
    let client = world
        .transaction_clients
        .get(&client)
        .assured("the reading client is connected")
        .clone();
    let mut after = None::<String>;
    let mut found = Vec::new();
    let mut replies_without_a_row = 0_usize;
    loop {
        nervix_primitives::task::consume_budget().await;
        assert!(
            Instant::now() < deadline,
            "the read ends within {within}, {replies_without_a_row} replies had no row"
        );
        let clause = after_clause(after.as_deref());
        let state = state_read(&client, format!("{statement}{clause} FORMAT JSON;")).await;
        let page = state_table(&state);
        let index = state_column(page, &column);
        let before = found.len();
        for frame in &page.frames {
            for row in frame.batch().rows() {
                found.push(CellValue::of(
                    row.get(index).assured("every column has a cell"),
                    &page.columns[index].field.ty,
                ));
            }
        }
        let Some(token) = &page.continuation else {
            break;
        };
        if found.len() == before {
            replies_without_a_row = replies_without_a_row
                .checked_add(1)
                .assured("the scenario's deadline bounds its replies");
        }
        after = Some(token.clone());
    }
    assert_eq!(found, [CellValue::Number(expected.into())]);
    assert!(
        replies_without_a_row > 0,
        "the condition is slow enough to pass the time limit before the last row"
    );
}

fn deadline_in(within: &str) -> Instant {
    let within = parse_duration_text(within).assured("the step names a duration");
    Instant::now()
        .checked_add(within)
        .assured("a scenario's deadline fits the clock")
}
