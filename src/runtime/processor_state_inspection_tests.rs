//! The rows a reorderer holds back and the records a correlator keeps waiting, as pages of their
//! state tables show them and as a count adds them up.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The order of held rows and where a page goes on while they come and go, the columns
//!   a table adds to them, what a page of them is charged, and what a read learns of a unit that
//!   still restores or of a branch that ends while it is asked. Also how the tests of the branch
//!   tasks ask a branch what it holds.
//! - **Depends on.** The production reorderer buffer and correlator state, a unit's production
//!   answers, and the page reader with its fixtures.
//! - **Must not know.** How a page walks its branches and where it ends, which the page driver's
//!   tests own, sessions, Row frames or the interconnect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::{num::NonZeroUsize, ops::Range};

use arrow_array::{
    RecordBatch,
    cast::AsArray as _,
    types::{TimestampNanosecondType, UInt32Type, UInt64Type},
};
use arrow_schema::{DataType, Field};
use nervix_models::{HeldRowPosition, ParseAsType, SchemaField, StateTableRowPositions, Timestamp};
use nervix_primitives::sync::blocking::Mutex;
use nonzero_ext::nonzero;

use super::*;
use crate::{
    runtime::{
        state_table_filter::StateTableKey,
        state_table_read::{
            StateTablePage,
            fixtures::{TableNode, column, layout, read_to_end, row_tenants, tenant},
        },
    },
    runtime_ack::AckSet,
    runtime_schema::{RuntimeRecordMetadata, RuntimeValue, test_runtime_row},
};

impl ProcessorBranchTask {
    /// What the branch answers an inspection with.
    pub(in crate::runtime) async fn inspected(
        &self,
    ) -> error_stack::Result<HeldRowsView, BranchStateReadError> {
        inspect_branch_view(self).await
    }
}

impl SelectedStateBranch {
    /// What the branch answers an inspection with.
    pub(in crate::runtime) async fn inspected(
        &self,
    ) -> error_stack::Result<HeldRowsView, BranchStateReadError> {
        self.task().inspected().await
    }
}

impl HeldRowsView {
    /// The records a correlator branch keeps waiting, or nothing for a branch of another kind.
    pub(in crate::runtime) fn waiting_records(&self) -> Option<Vec<RuntimeRow>> {
        let Self::Correlator(_) = self else {
            return None;
        };
        let mut records = Vec::new();
        self.visit(|held| {
            if let HeldRows::Record(record) = held {
                records.push(record.row.clone());
            }
        });
        Some(records)
    }

    /// How many rows the view shows.
    pub(in crate::runtime) fn rows(&self) -> usize {
        let mut rows = 0;
        self.visit(|held| {
            rows += match held {
                HeldRows::Batch(held) => held.batch.batch().num_rows(),
                HeldRows::Record(_) => 1,
            };
        });
        rows
    }
}

/// How long the processors of these tests let a row wait.
const MAX_TIME: Duration = Duration::from_nanos(600);

/// When the branches of these tests are asked what they hold.
const ASKED_AT: i64 = 1_200;

/// The bytes of a note in the tests that do not care.
const NOTE: usize = 9;

fn at(nanos: i64) -> Timestamp {
    Timestamp::from_unix_nanos(nanos)
}

/// The schema of the rows the tests hold.
fn row_schema() -> Arc<CompiledSchema> {
    test_schema(&[
        ("sequence", ParseAsType::U64),
        ("note", ParseAsType::String),
    ])
}

/// One batch of the rows numbered `sequences`, with notes of `width` bytes, as a reorderer takes
/// it: the rows arrived in the order of their numbers, and the ordering key of each is ten times
/// its number.
fn batch(sequences: Range<u64>, width: usize) -> (RelayRecordBatch, Arc<ReordererOrdering>) {
    let mut messages = Vec::new();
    let mut order = Vec::new();
    for sequence in sequences {
        messages.push(RelayMessage {
            key: None,
            record: test_runtime_row([
                ("sequence".to_owned(), RuntimeValue::U64(sequence)),
                ("note".to_owned(), RuntimeValue::String("n".repeat(width))),
            ]),
            acks: AckSet::empty(),
        });
        order.push(ReordererRowOrder {
            key: vec![ReorderKeyPart::UInt64(sequence * 10)],
            arrival_sequence: sequence,
        });
    }
    let batch = RelayRecordBatch::from_messages(row_schema(), messages)
        .assured("every fixture row matches the fixture schema");
    (batch, Arc::new(ReordererOrdering::new(order, None)))
}

/// When the batch that begins with the row numbered `first` arrives.
fn arrival(first: u64) -> Timestamp {
    let first = i64::try_from(first).assured("the tests number a few rows");
    at(1_000 + first)
}

/// A route of a reorderer that took a batch for each of `batches`, one after another.
fn taken(batches: impl IntoIterator<Item = Range<u64>>, width: usize) -> ReordererOutputBuffer {
    let mut buffer = ReordererOutputBuffer::default();
    for sequences in batches {
        let received_at = arrival(sequences.start);
        let (batch, order) = batch(sequences, width);
        buffer.push(batch, order, received_at);
    }
    buffer
}

/// One batch with the rows `sequences`, as the only one of its route.
fn one_batch(sequences: Range<u64>) -> [Range<u64>; 1] {
    [sequences]
}

/// What a branch shows of one route that took `batches` and has not released them.
fn route(batches: &[Range<u64>], flush: RouteFlush) -> ReordererRouteHeld {
    ReordererRouteHeld {
        batches: taken(batches.iter().cloned(), NOTE).held_snapshot(),
        flush: Some(flush),
    }
}

/// What a reorderer branch with these routes answers an inspection with. Its ordering key is one
/// number of 32 bits, `rank`.
fn held_back(routes: impl IntoIterator<Item = ReordererRouteHeld>) -> HeldRowsView {
    let program = compile_reorderer_program(
        &named("held_notifications"),
        &test_key_plan(
            "SET rank = CAST::<U32>(input.sequence)",
            &[OptionalTestField {
                name: "rank",
                ty: ParseAsType::U32,
                optional: false,
            }],
        ),
        &row_schema(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .assured("the fixture's ordering key compiles");
    HeldRowsView::Reorderer(ReordererHeldRows {
        pending_bytes: 0,
        key: Some((
            program.program.clone(),
            program.key_column_offset,
            program.key_count,
        )),
        max_time: MAX_TIME,
        taken_at: at(ASKED_AT),
        routes: Some(routes.into_iter().collect()),
    })
}

/// What a reorderer branch answers whose one route holds what `buffer` holds.
fn held_view(buffer: &mut ReordererOutputBuffer) -> HeldRowsView {
    held_back([ReordererRouteHeld {
        batches: buffer.held_snapshot(),
        flush: Some(RouteFlush::Unarmed),
    }])
}

/// The columns of a reorderer's table: the rows' own, the three the table adds, and the one field
/// of the ordering key.
fn pending_columns() -> [SchemaField; 6] {
    [
        column("sequence", ParseAsType::U64),
        column("note", ParseAsType::String),
        column("output", ParseAsType::U32),
        column("received_at", ParseAsType::Datetime),
        column("release_at", ParseAsType::Datetime),
        column("rank", ParseAsType::U32),
    ]
}

/// One row a reorderer holds back, as its table lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingListed {
    tenant: String,
    output: u32,
    sequence: u64,
    received_at: Timestamp,
    release_at: Timestamp,
    rank: u32,
}

/// The row numbered `sequence` of a batch that arrived at `received_at`, on a route that releases
/// its rows at `release_at`.
fn pending(
    tenant: &str,
    output: u32,
    sequence: u64,
    received_at: Timestamp,
    release_at: Timestamp,
) -> PendingListed {
    PendingListed {
        tenant: tenant.to_owned(),
        output,
        sequence,
        received_at,
        release_at,
        rank: u32::try_from(sequence * 10).assured("the tests number a few rows"),
    }
}

/// The rows a page lists as those of an unarmed route that took `batches`.
fn unarmed(tenant: &str, output: u32, batches: &[Range<u64>]) -> Vec<PendingListed> {
    let first = batches[0].start;
    let release_at = checked_add_duration_to_timestamp(arrival(first), MAX_TIME);
    let mut rows = Vec::new();
    for sequences in batches {
        let received_at = arrival(sequences.start);
        for sequence in sequences.clone() {
            rows.push(pending(tenant, output, sequence, received_at, release_at));
        }
    }
    rows
}

/// The rows of a reorderer's `page`, each at the position the page gives it.
fn pending_rows(page: &StateTablePage) -> Vec<PendingListed> {
    let StateTableRowPositions::HeldRows(positions) = &page.positions else {
        panic!("a reorderer's rows stand at a route and an arrival number");
    };
    let mut rows = Vec::new();
    let Some(batch) = page.batches.first() else {
        assert!(positions.is_empty());
        return rows;
    };
    let sequences = batch.column(0).as_primitive::<UInt64Type>();
    let outputs = batch.column(2).as_primitive::<UInt32Type>();
    let received = batch.column(3).as_primitive::<TimestampNanosecondType>();
    let releases = batch.column(4).as_primitive::<TimestampNanosecondType>();
    let ranks = batch.column(5).as_primitive::<UInt32Type>();
    for (row, tenant) in row_tenants(page).into_iter().enumerate() {
        let listed = PendingListed {
            tenant,
            output: outputs.value(row),
            sequence: sequences.value(row),
            received_at: at(received.value(row)),
            release_at: at(releases.value(row)),
            rank: ranks.value(row),
        };
        let position = HeldRowPosition {
            route: listed.output,
            arrival: listed.sequence,
        };
        assert_eq!(positions[row], position);
        rows.push(listed);
    }
    assert_eq!(rows.len(), batch.num_rows(), "each row stands in a run");
    assert_eq!(rows.len(), positions.len());
    rows
}

/// The columns of one side of a correlator: the records' own, the two the table adds, and the one
/// field of the key the records wait under.
fn waiting_columns() -> [SchemaField; 5] {
    [
        column("sequence", ParseAsType::U64),
        column("note", ParseAsType::String),
        column("received_at", ParseAsType::Datetime),
        column("timeout_at", ParseAsType::Datetime),
        column("order_id", ParseAsType::String),
    ]
}

/// The key the record numbered `sequence` waits under.
fn order_id(sequence: u64) -> String {
    format!("o{sequence}")
}

/// What a correlator branch in `state` answers an inspection with. The key of its records is one
/// text, `order_id`.
fn waiting_view(state: &mut CorrelatorBranchState) -> HeldRowsView {
    let programs = compile_correlator_key_programs(
        &named("held_notifications"),
        &test_correlation_key_plan(
            "SET order_id = left.note",
            "SET order_id = right.note",
            &[OptionalTestField {
                name: "order_id",
                ty: ParseAsType::String,
                optional: false,
            }],
        ),
        &row_schema(),
        &row_schema(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .assured("the fixture's correlation key compiles");
    let key = (programs.left.program.clone(), programs.left.key_count);
    HeldRowsView::correlator(state, Some(key), MAX_TIME)
}

/// The numbers the records of a correlator's `page` carry themselves. The record numbered `n`
/// arrived at `n` ns, waits for [`MAX_TIME`] and shows the key it waits under.
fn waiting_records(page: &StateTablePage) -> Vec<u64> {
    let Some(batch) = page.batches.first() else {
        return Vec::new();
    };
    let sequences = batch.column(0).as_primitive::<UInt64Type>();
    let received = batch.column(2).as_primitive::<TimestampNanosecondType>();
    let timeouts = batch.column(3).as_primitive::<TimestampNanosecondType>();
    let orders = batch.column(4).as_string::<i32>();
    for (row, sequence) in sequences.values().iter().enumerate() {
        assert_eq!(at(received.value(row)), arrived(*sequence));
        assert_eq!(
            at(timeouts.value(row)),
            checked_add_duration_to_timestamp(arrived(*sequence), MAX_TIME)
        );
        assert_eq!(orders.value(row), order_id(*sequence));
    }
    sequences.values().to_vec()
}

fn arrived(sequence: u64) -> Timestamp {
    at(i64::try_from(sequence).assured("the tests number a few records"))
}

/// Makes the records numbered `sequences` wait on `side`, with notes of `width` bytes.
fn wait_on(
    state: &mut CorrelatorBranchState,
    side: CorrelatorSide,
    sequences: Range<u64>,
    width: usize,
) {
    let (batch, _) = batch(sequences.clone(), width);
    let inputs = state.side_inputs(ahash::HashMap::default());
    for (index, sequence) in sequences.enumerate() {
        let message = RelayMessage {
            key: None,
            record: batch
                .runtime_row(index)
                .assured("the batch was built with a row for each number"),
            acks: AckSet::empty(),
        };
        let waiting =
            CorrelatorPendingMessage::arriving(arrived(sequence), message, inputs.clone());
        let key = CorrelationKeyValue::new(vec![ReorderKeyPart::Utf8(order_id(sequence))]);
        state.wait_on(side, key, waiting);
    }
}

/// A branch task's handle, as a unit's registry keeps it, and the commands that task receives.
fn branch_channels() -> (ProcessorBranchTask, mpsc::Receiver<ProcessorBranchCommand>) {
    let (input, _input) = mpsc::channel(1);
    let (commands, received) = mpsc::channel(1);
    let branch = ProcessorBranchTask {
        input,
        commands,
        delivery_lifetime: nervix_primitives::sync::CancellationToken::new(),
        task: Mutex::new(None),
        work: None,
        continued_copy: None,
        claimed: None,
        wasm_generation: None,
        rest_tx: None,
        claim_rest: None,
        claimed_copy: None,
    };
    (branch, received)
}

/// What a test unit runs. A branch that ends changes it before its task goes away, as the unit
/// that ends it does.
type Running = Arc<Mutex<ProcessorParts>>;

fn list(running: &Running, key: Option<BranchKey>) -> mpsc::Receiver<ProcessorBranchCommand> {
    let (branch, commands) = branch_channels();
    let slot = ProcessorBranchSlot::Live(Box::new(branch));
    running.lock().restored(key, at(0), 1, slot);
    commands
}

/// Answers every inspection with what the branch shows then.
async fn answer(
    mut commands: mpsc::Receiver<ProcessorBranchCommand>,
    shown: watch::Receiver<HeldRowsView>,
) {
    while let Some(command) = commands.recv().await {
        nervix_primitives::task::consume_budget().await;
        let ProcessorBranchCommand::Inspect { response } = command else {
            panic!("a read asks a branch for nothing but what it holds");
        };
        answer_branch_state(response, shown.borrow().clone());
    }
}

/// A reorderer or correlator unit that says which branches it runs as the production one does.
struct HoldingUnit {
    node: TableNode,
    running: Running,
}

impl HoldingUnit {
    /// A unit whose branch table lists `tenants`. A test says which of them it runs.
    fn of_tenants<'a>(kind: ModelKind, tenants: impl IntoIterator<Item = &'a str>) -> Self {
        let runtime = Runtime::default();
        let mut node = TableNode::of_tenants(runtime, kind, "held_notifications", tenants);
        let running: Running = Arc::new(Mutex::new(ProcessorParts::over_named_partition(
            &node.runtime,
            &node.domain,
            &named("test_branch"),
            &NodeUnitRef::new(node.node.clone(), Unit::SINGLE),
        )));
        let mut asked = node.take_reads();
        let restore = node.restore.subscribe();
        let instances = running.clone();
        nervix_primitives::task::spawn(async move {
            while let Some(read) = asked.recv().await {
                nervix_primitives::task::consume_budget().await;
                let pending = matches!(*restore.borrow(), UnitRestore::Pending);
                let instances = instances.lock();
                match read {
                    ProcessorUnitRead::ListStateBranches { response } => {
                        SelectedStateBranch::answer_all(response, &instances, pending);
                    }
                    ProcessorUnitRead::FindStateBranch { key, response } => {
                        SelectedStateBranch::answer(response, &instances, key, pending);
                    }
                    ProcessorUnitRead::LocateBranches(_) => {
                        panic!("no statement changes the state of this unit")
                    }
                    ProcessorUnitRead::CheckTakenOver { .. } => {
                        panic!("no partition transition checks takeover on this unit")
                    }
                    ProcessorUnitRead::PartitionOfBranch(_) => {
                        panic!("this unit offers no branch to another partition")
                    }
                }
            }
        });
        Self { node, running }
    }

    /// Runs the branch of `name`, which holds what `held` shows until the test shows it something
    /// else.
    fn run(&self, name: &str, held: HeldRowsView) -> watch::Sender<HeldRowsView> {
        let (shown, view) = watch::channel(held);
        let commands = list(&self.running, Some(tenant(name)));
        nervix_primitives::task::spawn(answer(commands, view));
        shown
    }

    /// Runs the branch of `name` until something asks what it holds. It then ends without an
    /// answer, and `replace` tells the unit's registry what became of it.
    fn run_until_asked(
        &self,
        name: &str,
        replace: impl FnOnce(&Running, Option<BranchKey>) + Send + 'static,
    ) {
        let key = Some(tenant(name));
        let mut commands = list(&self.running, key.clone());
        let running = self.running.clone();
        nervix_primitives::task::spawn(async move {
            let asked = commands.recv().await;
            replace(&running, key);
            drop(asked);
        });
    }

    /// Every row of a reorderer, read with at most `rows` rows a page.
    async fn pending(&self, rows: usize) -> Vec<PendingListed> {
        let section = ProcessorStateSection::Pending;
        let pages = self
            .node
            .section_pages(section, &pending_columns(), rows)
            .await;
        pages.iter().flat_map(pending_rows).collect()
    }
}

/// A reorderer's rows stand by branch, by route and by arrival, each beside the times and the
/// ordering key the table adds. Pages of every length list the same rows.
#[nervix_primitives::test]
async fn a_reorderers_rows_stand_by_branch_by_route_and_by_arrival() {
    let unit = HoldingUnit::of_tenants(ModelKind::Reorderer, ["acme", "beta", "gamma"]);
    // The second route of acme let go of the first batch already. Beta holds nothing.
    let both = [0..2, 2..5];
    let later = one_batch(2..5);
    let acme = [
        route(&both, RouteFlush::Unarmed),
        route(&later, RouteFlush::Unarmed),
    ];
    let _acme = unit.run("acme", held_back(acme));
    let _beta = unit.run("beta", held_back([route(&[], RouteFlush::Unarmed)]));
    let alone = one_batch(7..8);
    let gamma = [
        route(&[], RouteFlush::Unarmed),
        route(&alone, RouteFlush::Unarmed),
    ];
    let _gamma = unit.run("gamma", held_back(gamma));

    let mut listed = unarmed("acme", 0, &both);
    listed.extend(unarmed("acme", 1, &later));
    listed.extend(unarmed("gamma", 1, &alone));
    for rows in 1..=listed.len() + 1 {
        assert_eq!(unit.pending(rows).await, listed);
    }
}

/// A row leaves with its route: once the route's first row waited `MAX TIME`, or when the route is
/// flushed if that comes first. A route that flushes at once does so when the branch is asked.
#[nervix_primitives::test]
async fn a_row_shows_when_its_route_lets_it_go() {
    let unit = HoldingUnit::of_tenants(ModelKind::Reorderer, ["acme"]);
    let held = [3..4, 7..8];
    let flushes = [
        (RouteFlush::Unarmed, at(1_603)),
        (RouteFlush::At(at(1_500)), at(1_500)),
        (RouteFlush::At(at(2_000)), at(1_603)),
        (RouteFlush::Immediate, at(ASKED_AT)),
    ];
    let routes = flushes.map(|(flush, _)| route(&held, flush));
    let _acme = unit.run("acme", held_back(routes));
    let mut listed = Vec::new();
    for (output, (_, release_at)) in (0..).zip(flushes) {
        listed.push(pending("acme", output, 3, at(1_003), release_at));
        listed.push(pending("acme", output, 7, at(1_007), release_at));
    }
    assert_eq!(unit.pending(usize::MAX).await, listed);
}

/// A page goes on behind the row the page before it ended with, also once that row has left. What
/// was there all along is listed once, and what arrives behind the reader is not listed.
#[nervix_primitives::test]
async fn a_read_goes_on_while_a_reorderer_takes_and_releases_rows() {
    let unit = HoldingUnit::of_tenants(ModelKind::Reorderer, ["acme", "beta"]);
    let two = [0..2, 2..4];
    let three = [0..2, 2..4, 4..6];
    let four = [0..2, 2..4, 4..6, 6..8];
    let acme = unit.run(
        "acme",
        held_back([
            route(&two, RouteFlush::Unarmed),
            route(&two, RouteFlush::Unarmed),
        ]),
    );
    let _beta = unit.run("beta", held_back([route(&two, RouteFlush::Unarmed)]));
    let table = unit.node.section(ProcessorStateSection::Pending);
    let mut read = unit.node.read(&table, &layout(&pending_columns()));
    read.bounds.rows = nonzero!(3_usize);
    let mut listed = pending_rows(&unit.node.next_page(&mut read).await);
    assert_eq!(listed, unarmed("acme", 0, &two)[..3]);

    // The first route lets its rows go, and both routes take another batch.
    acme.send_replace(held_back([
        route(&three[2..], RouteFlush::Unarmed),
        route(&three, RouteFlush::Unarmed),
    ]));
    listed.extend(pending_rows(&unit.node.next_page(&mut read).await));

    // The read has come to the second route when both take one more batch.
    acme.send_replace(held_back([
        route(&four[2..], RouteFlush::Unarmed),
        route(&four, RouteFlush::Unarmed),
    ]));
    read.bounds.rows = NonZeroUsize::MAX;
    let executor = unit.node.runtime.inspection_executor();
    for page in unit.node.pages(executor, read).await {
        listed.extend(pending_rows(&page));
    }
    let mut expected = unarmed("acme", 0, &two)[..3].to_vec();
    expected.extend(unarmed("acme", 0, &three[2..]));
    expected.extend(unarmed("acme", 1, &four));
    expected.extend(unarmed("beta", 0, &two));
    assert_eq!(listed, expected);
}

/// Each side of a correlator is a table of its own, in the order its records arrived. A record's
/// place is its number on that side, so a page goes on behind a record that has left.
#[nervix_primitives::test]
async fn a_read_of_one_side_goes_on_while_its_records_come_and_go() {
    let unit = HoldingUnit::of_tenants(ModelKind::Correlator, ["acme", "beta"]);
    let mut acme = CorrelatorBranchState::default();
    wait_on(&mut acme, CorrelatorSide::Left, 1..5, NOTE);
    wait_on(&mut acme, CorrelatorSide::Right, 5..6, NOTE);
    let shown = unit.run("acme", waiting_view(&mut acme));
    let mut beta = CorrelatorBranchState::default();
    wait_on(&mut beta, CorrelatorSide::Right, 7..9, NOTE);
    let _beta = unit.run("beta", waiting_view(&mut beta));

    for rows in 1..=4 {
        let right = unit
            .node
            .section_pages(ProcessorStateSection::Right, &waiting_columns(), rows)
            .await;
        let mut listed = Vec::new();
        for page in &right {
            listed.extend(row_tenants(page).into_iter().zip(waiting_records(page)));
        }
        let expected = [("acme", 5), ("beta", 7), ("beta", 8)];
        assert_eq!(listed, expected.map(|(name, row)| (name.to_owned(), row)));
    }

    let table = unit.node.section(ProcessorStateSection::Left);
    let mut read = unit.node.read(&table, &layout(&waiting_columns()));
    read.bounds.rows = nonzero!(2_usize);
    let page = unit.node.next_page(&mut read).await;
    assert_eq!(waiting_records(&page), [1, 2]);
    assert_eq!(
        page.positions,
        StateTableRowPositions::HeldRecords(vec![1, 2])
    );

    // The first three records waited long enough, and two more arrived.
    let given_up = acme.take_timed_out(MAX_TIME, at(603));
    assert_eq!(given_up.len(), 3);
    wait_on(&mut acme, CorrelatorSide::Left, 10..12, NOTE);
    shown.send_replace(waiting_view(&mut acme));
    read.bounds.rows = NonZeroUsize::MAX;
    let executor = unit.node.runtime.inspection_executor();
    let pages = unit.node.pages(executor, read).await;
    let [rest] = pages.as_slice() else {
        panic!("one page holds what is left of the side");
    };
    assert_eq!(waiting_records(rest), [4, 10, 11]);
    assert_eq!(
        rest.positions,
        StateTableRowPositions::HeldRecords(vec![4, 5, 6])
    );
}

/// A condition reads the key that a row is ordered by or waits under, which its table keeps apart
/// from the row's state.
#[nervix_primitives::test]
async fn a_condition_reads_the_key_that_held_rows_carry() {
    let conditions = ["ordering_key.rank = 10", "correlation_key.order_id = 'o1'"];
    for (held, condition) in holding(NOTE).into_iter().zip(conditions) {
        let node = &held.unit.node;
        let (_, state) = held
            .columns
            .split_last()
            .assured("the last column of either table is its key");
        let key = StateTableKey::of_section(held.section, &held.columns[state.len()..]);
        let table = node.section(held.section);
        let mut read = node.read(&table, &layout(&held.columns));
        read.condition = Some(node.keyed_condition(condition, state, key));
        let page = node.page(node.runtime.inspection_executor(), &read).await;
        let batch = page
            .batches
            .first()
            .assured("both branches hold such a row");
        let sequences = batch.column(0).as_primitive::<UInt64Type>().values();
        let kept: Vec<_> = row_tenants(&page)
            .into_iter()
            .zip(sequences.iter().copied())
            .collect();
        let expected = [("acme", 1), ("beta", 1)];
        assert_eq!(kept, expected.map(|(name, row)| (name.to_owned(), row)));
    }
}

/// A unit that still restores its branches refuses a page and a count without asking any of them,
/// so neither shows a state as complete that is not. Once it has restored, both show the branch.
#[nervix_primitives::test]
async fn a_unit_still_restoring_its_branches_refuses_without_asking_one() {
    let unit = HoldingUnit::of_tenants(ModelKind::Reorderer, ["acme"]);
    unit.node.restore.send_replace(UnitRestore::Pending);
    let mut commands = list(&unit.running, Some(tenant("acme")));
    let columns = pending_columns();
    let refused = unit
        .node
        .section_refusal(ProcessorStateSection::Pending, &columns)
        .await;
    assert!(
        matches!(
            refused.current_context(),
            ProcessorStatePageError::Unrestored
        ),
        "the page is refused as unrestored, found {refused:?}"
    );
    let refused = unit.node.count().await.err();
    let refused = refused.assured("a unit that still restores cannot tell what it holds");
    assert!(matches!(
        refused.current_context(),
        ProcessorStatePageError::Unrestored
    ));
    assert!(
        commands.try_recv().is_err(),
        "no branch was asked what it holds"
    );

    unit.node.restore.send_replace(UnitRestore::Finished);
    let held = one_batch(0..3);
    let (_shown, view) = watch::channel(held_back([route(&held, RouteFlush::Unarmed)]));
    nervix_primitives::task::spawn(answer(commands, view));
    assert_eq!(unit.pending(usize::MAX).await, unarmed("acme", 0, &held));
    let counts = unit.node.count().await.assured("the unit has restored");
    assert_eq!((counts.branches, counts.rows), (1, 3));
}

/// The branch table of a node that was out of reach can lack a branch. The unit knows that it has
/// such a branch only once it has restored it. So a page of a unit that still restores is refused
/// even where the table lists nothing, and does not show an empty state.
#[nervix_primitives::test]
async fn a_unit_still_restoring_its_branches_refuses_although_no_branch_is_listed() {
    let unit = HoldingUnit::of_tenants(ModelKind::Reorderer, []);
    unit.node.restore.send_replace(UnitRestore::Pending);
    let refused = unit
        .node
        .section_refusal(ProcessorStateSection::Pending, &pending_columns())
        .await;
    assert!(
        matches!(
            refused.current_context(),
            ProcessorStatePageError::Unrestored
        ),
        "the page is refused as unrestored, found {refused:?}"
    );

    unit.node.restore.send_replace(UnitRestore::Finished);
    assert_eq!(unit.pending(usize::MAX).await, []);
}

/// A branch can end while a read asks it. The read then looks its key up again: the unit runs
/// another branch for it, or none, and a table shows the rows of the branch that runs.
#[nervix_primitives::test]
async fn a_branch_that_ends_while_it_is_asked_leaves_its_key_to_the_next_one() {
    let names = ["acme", "beta", "gamma"];
    let unit = HoldingUnit::of_tenants(ModelKind::Reorderer, names);
    let held = one_batch(0..2);
    let ended = |running: &Running, key: Option<BranchKey>| {
        running.lock().remove(&key);
    };
    let begun_again = |running: &Running, key: Option<BranchKey>| {
        running.lock().remove(&key);
        let commands = list(running, key);
        let (_shown, view) =
            watch::channel(held_back([route(&one_batch(4..5), RouteFlush::Unarmed)]));
        nervix_primitives::task::spawn(answer(commands, view));
    };
    let run_all = || {
        unit.run_until_asked("acme", ended);
        unit.run_until_asked("beta", begun_again);
        unit.run("gamma", held_back([route(&held, RouteFlush::Unarmed)]))
    };
    let mut expected = unarmed("beta", 0, &one_batch(4..5));
    expected.extend(unarmed("gamma", 0, &held));
    let _gamma = run_all();
    assert_eq!(unit.pending(usize::MAX).await, expected);

    let _gamma = run_all();
    let counts = unit
        .node
        .count()
        .await
        .assured("two branches tell what they hold");
    assert_eq!((counts.branches, counts.rows), (2, 3));
}

/// A task that ended while its unit still lists its branch leaves nobody who can say what the
/// branch holds, so the page is refused instead of showing the branch as empty.
#[nervix_primitives::test]
async fn a_branch_that_ended_but_is_still_listed_fails_the_page() {
    let unit = HoldingUnit::of_tenants(ModelKind::Reorderer, ["acme"]);
    unit.run_until_asked("acme", |_, _| {});
    let columns = pending_columns();
    let refused = unit
        .node
        .section_refusal(ProcessorStateSection::Pending, &columns)
        .await;
    assert!(
        matches!(refused.current_context(), ProcessorStatePageError::Branch),
        "nothing tells what the branch holds, found {refused:?}"
    );
}

/// A processor has the tables of its own kind only.
#[nervix_primitives::test]
async fn a_table_the_processor_does_not_keep_is_refused() {
    let unit = HoldingUnit::of_tenants(ModelKind::Reorderer, ["acme"]);
    let _acme = unit.run("acme", HeldRowsView::Unsupported);
    for section in [ProcessorStateSection::Left, ProcessorStateSection::Pending] {
        let refused = unit.node.section_refusal(section, &pending_columns()).await;
        assert!(
            matches!(
                refused.current_context(),
                ProcessorStatePageError::NoSuchTable
            ),
            "the unit keeps no such table, found {refused:?}"
        );
    }
}

/// An ordering key that does not have the type its table announces fails the page rather than
/// showing another number.
#[nervix_primitives::test]
async fn a_key_part_outside_its_column_type_fails_the_page() {
    let unit = HoldingUnit::of_tenants(ModelKind::Reorderer, ["acme"]);
    let (batch, _) = batch(0..1, NOTE);
    let order = ReordererOrdering::new(
        vec![ReordererRowOrder {
            key: vec![ReorderKeyPart::UInt64(u64::from(u32::MAX) + 1)],
            arrival_sequence: 0,
        }],
        None,
    );
    let mut buffer = ReordererOutputBuffer::default();
    buffer.push(batch, Arc::new(order), arrival(0));
    let _acme = unit.run("acme", held_view(&mut buffer));
    let columns = pending_columns();
    let refused = unit
        .node
        .section_refusal(ProcessorStateSection::Pending, &columns)
        .await;
    assert!(
        matches!(refused.current_context(), ProcessorStatePageError::Columns),
        "no number of 32 bits is this row's rank, found {refused:?}"
    );
}

/// A record whose key lacks a field that its table announces fails the page.
#[nervix_primitives::test]
async fn a_key_without_every_field_fails_the_page() {
    let unit = HoldingUnit::of_tenants(ModelKind::Correlator, ["acme"]);
    let mut acme = CorrelatorBranchState::default();
    let message = RelayMessage {
        key: None,
        record: batch(0..1, NOTE)
            .0
            .runtime_row(0)
            .assured("the batch was built with one row"),
        acks: AckSet::empty(),
    };
    let inputs = acme.side_inputs(ahash::HashMap::default());
    let waiting = CorrelatorPendingMessage::arriving(arrived(0), message, inputs);
    acme.wait_on(
        CorrelatorSide::Left,
        CorrelationKeyValue::new(Vec::new()),
        waiting,
    );
    let _acme = unit.run("acme", waiting_view(&mut acme));
    let refused = unit
        .node
        .section_refusal(ProcessorStateSection::Left, &waiting_columns())
        .await;
    assert!(
        matches!(refused.current_context(), ProcessorStatePageError::Columns),
        "the record names no order, found {refused:?}"
    );
}

/// A count covers what every branch holds on every route, and the memory behind it once, however
/// many routes hold the same rows.
#[nervix_primitives::test]
async fn a_count_adds_up_what_the_branches_of_a_reorderer_hold() {
    let unit = HoldingUnit::of_tenants(ModelKind::Reorderer, ["acme", "beta"]);
    let (shared, order) = batch(0..3, NOTE);
    let bytes = shared.batch.estimated_bytes();
    let held = HeldReordererBatch::of(&shared, &order, arrival(0));
    let mut journal = HeldRowsJournal::default();
    journal.hold(held);
    let mut on_route = || ReordererRouteHeld {
        batches: journal.snapshot(),
        flush: Some(RouteFlush::Unarmed),
    };
    let routes = [on_route(), on_route()];
    let _acme = unit.run("acme", held_back(routes));
    let _beta = unit.run(
        "beta",
        held_back([route(&one_batch(5..6), RouteFlush::Unarmed)]),
    );

    let counts = unit
        .node
        .count()
        .await
        .assured("both branches tell what they hold");
    assert_eq!((counts.branches, counts.rows), (2, 7));
    let single = batch(5..6, NOTE).0.batch.estimated_bytes();
    assert_eq!(counts.bytes, 2 * bytes + single);
    let memory = counts
        .resident_memory
        .assured("a reorderer tells what its rows keep in memory");
    let mut expected = StateMemoryMeasure::default();
    held_back([on_route()]).measure_memory(&mut expected);
    held_back([route(&one_batch(5..6), RouteFlush::Unarmed)]).measure_memory(&mut expected);
    assert_eq!(memory, expected.report());
}

/// A record keeps the whole batch it arrived in. Records of one batch count its bytes once, also
/// when some of them have left, and both sides of the branch count.
#[nervix_primitives::test]
async fn a_count_takes_the_batch_that_waiting_records_share_once() {
    let unit = HoldingUnit::of_tenants(ModelKind::Correlator, ["acme", "beta"]);
    let mut acme = CorrelatorBranchState::default();
    wait_on(&mut acme, CorrelatorSide::Left, 1..5, NOTE);
    wait_on(&mut acme, CorrelatorSide::Left, 10..12, NOTE);
    wait_on(&mut acme, CorrelatorSide::Right, 20..21, NOTE);
    let given_up = acme.take_timed_out(MAX_TIME, at(602));
    assert_eq!(given_up.len(), 2);
    let _acme = unit.run("acme", waiting_view(&mut acme));
    let mut beta = CorrelatorBranchState::default();
    let _beta = unit.run("beta", waiting_view(&mut beta));

    let counts = unit
        .node
        .count()
        .await
        .assured("both branches tell what they hold");
    assert_eq!((counts.branches, counts.rows), (2, 5));
    let mut batches = 0;
    for sequences in [1..5, 10..12, 20..21] {
        batches += batch(sequences, NOTE).0.batch.estimated_bytes();
    }
    assert_eq!(counts.bytes, batches);
}

#[test]
fn gathering_nested_columns_charges_selected_values_and_their_offsets() {
    use arrow_array::builder::{FixedSizeListBuilder, ListBuilder, StringBuilder};

    let mut nested = FixedSizeListBuilder::new(ListBuilder::new(StringBuilder::new()), 2);
    for text in [
        "east".repeat(300),
        "other".repeat(20_000),
        "west".repeat(300),
    ] {
        nested.values().values().append_value(&text);
        nested.values().append(true);
        nested.values().append(true);
        nested.append(true);
    }
    let column: ArrayRef = StdArc::new(nested.finish());
    let schema = StdArc::new(arrow_schema::Schema::new(vec![Field::new(
        "tags",
        column.data_type().clone(),
        false,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![column])
        .assured("the nested column matches its schema");
    let batch = Arc::new(
        RuntimeRecordBatch::from_record_batch(schema, batch)
            .assured("the fixture holds the Arrow batch"),
    );
    let first = RuntimeRow::new(batch.clone(), 0, RuntimeRecordMetadata::test())
        .assured("fixture has an east row");
    let last =
        RuntimeRow::new(batch, 2, RuntimeRecordMetadata::test()).assured("fixture has a west row");
    let admitted = memory::payload_row(&first, true).assured("first row charge")
        + memory::payload_row(&last, false).assured("second row charge");
    let columns =
        payload_columns([&first, &last].into_iter()).assured("gathering copies two nested rows");
    let [tags] = columns.as_slice() else {
        panic!("the rows have one column");
    };
    assert!(matches!(tags.data_type(), DataType::FixedSizeList(_, 2)));
    assert_eq!(tags.len(), 2);
    memory::assert_buffers(columns.iter(), admitted);
    assert!(
        admitted < 100_000,
        "the unselected string never joins the output charge"
    );
}

/// A reorderer and a correlator that hold rows with notes of `width` bytes in two branches, each
/// with the table to read and its columns.
struct Holding {
    unit: HoldingUnit,
    section: ProcessorStateSection,
    columns: Vec<SchemaField>,
}

/// How many rows each branch of [`holding`] holds.
const EACH: u64 = 3;

fn holding(width: usize) -> [Holding; 2] {
    let names = ["acme", "beta"];
    let reorderer = HoldingUnit::of_tenants(ModelKind::Reorderer, names);
    let correlator = HoldingUnit::of_tenants(ModelKind::Correlator, names);
    for name in names {
        reorderer.run(name, held_view(&mut taken(one_batch(0..EACH), width)));
        let mut state = CorrelatorBranchState::default();
        wait_on(&mut state, CorrelatorSide::Left, 0..EACH, width);
        correlator.run(name, waiting_view(&mut state));
    }
    [
        Holding {
            unit: reorderer,
            section: ProcessorStateSection::Pending,
            columns: pending_columns().to_vec(),
        },
        Holding {
            unit: correlator,
            section: ProcessorStateSection::Left,
            columns: waiting_columns().to_vec(),
        },
    ]
}

/// A page is charged what its columns allocate and little more, so it neither holds memory nobody
/// counted nor ends early for memory it does not need.
#[nervix_primitives::test]
async fn a_page_is_charged_what_its_held_rows_allocate() {
    const WIDTH: usize = 64 * 1024;
    for held in holding(WIDTH) {
        let node = &held.unit.node;
        let table = node.section(held.section);
        let read = node.read(&table, &layout(&held.columns));
        let (page, charged) = node.charged_page(&read).await;
        let [batch] = page.batches.as_slice() else {
            panic!("a page its owner keeps stands in one batch");
        };
        assert_eq!(batch.num_rows(), 6);
        memory::assert_buffers(batch.columns().iter(), charged);
        let notes = u64::try_from(batch.num_rows() * WIDTH).assured("six notes have a length");
        assert!(
            charged < notes + notes / 10,
            "a page of {notes} bytes of notes is charged {charged}"
        );
    }
}

/// A page for another node encodes its reply from what it set aside while it took its rows, so it
/// never waits for memory it holds itself.
#[nervix_primitives::test]
async fn a_page_for_another_node_is_encoded_from_what_it_set_aside() {
    // Small rows are mostly times and ordering keys, long ones mostly notes.
    for width in [1, 64 * 1024] {
        for held in holding(width) {
            let node = &held.unit.node;
            let table = node.section(held.section);
            let read = node.read(&table, &layout(&held.columns));
            assert_eq!(node.rows_sent_alone(read).await, 6);
        }
    }
}

/// Rows that the bulk memory cannot hold together arrive in several pages, each with at least one
/// row, and every row arrives once and in order.
#[nervix_primitives::test]
async fn rows_beyond_the_bulk_memory_arrive_page_after_page() {
    const WIDTH: usize = 1024 * 1024;
    let unit = HoldingUnit::of_tenants(ModelKind::Reorderer, ["acme"]);
    let executor = unit.node.runtime.inspection_executor();
    let capacity = executor.memory(MemoryClass::Commands).capacity_bytes;
    let width = u64::try_from(WIDTH).assured("a note's length fits u64");
    let held = capacity / width + 8;
    let batches = (0..held).map(|sequence| sequence..sequence + 1);
    let _acme = unit.run("acme", held_view(&mut taken(batches, WIDTH)));
    let table = unit.node.section(ProcessorStateSection::Pending);
    let read = unit.node.read(&table, &layout(&pending_columns()));
    let pages = read_to_end(read, async |read| {
        let mut page = unit.node.page_within(executor, 1, read).await;
        // The reader is done with a page before it asks for the next one.
        page.memory = None;
        page
    })
    .await;
    assert!(pages.len() > 1, "no page holds more than the class does");
    let mut arrivals = Vec::new();
    for page in &pages {
        let rows = pending_rows(page);
        assert!(!rows.is_empty(), "every page brings the read further");
        arrivals.extend(rows.into_iter().map(|row| row.sequence));
    }
    assert_eq!(arrivals, (0..held).collect::<Vec<_>>());
}

#[test]
fn reorderer_state_memory_follows_two_interleaved_branches_and_an_old_read() {
    let executor = Executor::default();
    let pool = crate::runtime_schema::HeldArrowPool::of(&executor);
    let line = super::super::state_memory::line(&executor);
    let mut buffers = [
        ReordererOutputBuffer::counted(&line),
        ReordererOutputBuffer::counted(&line),
    ];
    let mut previous = 0;
    for round in 0..2 {
        for (branch, buffer) in (0_u64..).zip(&mut buffers) {
            let first = branch * 10 + round;
            let (mut batch, order) = batch(first..first + 1, NOTE);
            batch.claim_once(&pool);
            buffer.push(batch, order, at(0));
        }
        let mut memory = StateMemoryMeasure::default();
        for buffer in &mut buffers {
            held_view(buffer).measure_memory(&mut memory);
        }
        let current = memory.report().shared_input_bytes;
        assert!(current > previous, "new batches keep more backing alive");
        previous = current;
    }
    let old = held_view(&mut buffers[0]);
    for buffer in &mut buffers {
        buffer.clear();
        let mut memory = StateMemoryMeasure::default();
        held_view(buffer).measure_memory(&mut memory);
        assert_eq!(memory.report().shared_input_bytes, 0);
    }
    drop(buffers);
    assert!(
        executor.held_memory().report().total_bytes > 0,
        "the old read still holds its batch"
    );
    drop(old);
    assert_eq!(executor.held_memory().report().total_bytes, 0);
}
