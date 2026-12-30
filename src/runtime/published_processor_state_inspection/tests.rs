//! What a reader sees of the keys a deduplicator remembers and of the rows a window processor
//! retains.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The order and the positions of published keys and rows, what a read that goes on
//!   while they change returns, what a window says about itself live, sealed and restored, and what
//!   its pages and its counts take.
//! - **Depends on.** States published on one test node, and the production page reader over them.
//! - **Must not know.** Sessions, other nodes, or how a coordinator joins the pages of several
//!   units.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroUsize;

use arrow_array::{
    Array as _, RecordBatch,
    cast::AsArray as _,
    types::{Int64Type, TimestampNanosecondType, UInt32Type, UInt64Type},
};
use nervix_execution::{DataKind, ExecutionConfig, MemoryBudgets, OperationLimits};
use nervix_models::{SchemaField, SeenKeyPosition, StateTableReach, StateTableRowPositions};
use nonzero_ext::nonzero;
use ubyte::ByteUnit;

use super::{
    fixtures::{INCARNATION, LatencyWindows, SeenOrder, SeenOrders, WIDTH},
    opening::{open_sealed_window, try_open_sealed_window},
    *,
};
use crate::runtime::{
    UnitRestore,
    state_memory::StateMemoryMeasure,
    state_table_read::{
        StateTablePage,
        fixtures::{TableNode, hold_all_but, layout, read_to_end, row_tenants, tenant},
    },
    window_state::SealedWindowSnapshot,
};

/// One remembered order as a page lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ListedOrder {
    tenant: String,
    order: SeenOrder,
}

fn of_tenant(tenant: &str, orders: &[SeenOrder]) -> Vec<ListedOrder> {
    let mut listed = Vec::new();
    for order in orders {
        listed.push(ListedOrder {
            tenant: tenant.to_owned(),
            order: order.clone(),
        });
    }
    listed
}

fn listed_orders(page: &StateTablePage) -> Vec<ListedOrder> {
    let mut listed = Vec::new();
    let Some(batch) = page.batches.first() else {
        return listed;
    };
    let numbers = batch.column(0).as_primitive::<UInt64Type>();
    let notes = batch.column(1).as_string::<i32>();
    let seen = batch.column(2).as_primitive::<TimestampNanosecondType>();
    for (row, tenant) in row_tenants(page).into_iter().enumerate() {
        let note = if notes.is_null(row) {
            None
        } else {
            Some(notes.value(row).to_owned())
        };
        listed.push(ListedOrder {
            tenant,
            order: SeenOrder {
                number: numbers.value(row),
                note,
                seen_at: Timestamp::from_unix_nanos(seen.value(row)),
            },
        });
    }
    assert_eq!(listed.len(), batch.num_rows(), "each row stands in a run");
    listed
}

fn all_orders(pages: &[StateTablePage]) -> Vec<ListedOrder> {
    pages.iter().flat_map(listed_orders).collect()
}

/// Where the keys of `pages` stand, one after another.
fn key_positions(pages: &[StateTablePage]) -> Vec<SeenKeyPosition> {
    let mut positions = Vec::new();
    for page in pages {
        let StateTableRowPositions::SeenKeys(keys) = &page.positions else {
            panic!("a key stands at the time its branch first saw it");
        };
        positions.extend(keys.iter().copied());
    }
    positions
}

/// One retained row as a page lists it, by the number its window gave it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ListedRow {
    tenant: String,
    sequence: u64,
}

fn retained(tenant: &str, sequences: impl IntoIterator<Item = u64>) -> Vec<ListedRow> {
    let mut rows = Vec::new();
    for sequence in sequences {
        rows.push(ListedRow {
            tenant: tenant.to_owned(),
            sequence,
        });
    }
    rows
}

/// The rows of a `page` of the retained rows of [`LatencyWindows`], whose columns all say the
/// number of their row.
fn listed_rows(page: &StateTablePage) -> Vec<ListedRow> {
    let StateTableRowPositions::Sequences(positions) = &page.positions else {
        panic!("a retained row stands at the number its window gave it");
    };
    let mut listed = Vec::new();
    let Some(batch) = page.batches.first() else {
        assert!(positions.is_empty());
        return listed;
    };
    let sequences = batch.column(2).as_primitive::<UInt64Type>();
    for (row, tenant) in row_tenants(page).into_iter().enumerate() {
        let sequence = sequences.value(row);
        let number = i64::try_from(sequence).assured("the tests number a few rows");
        for column in [0, 4, 5] {
            let column = batch.column(column).as_primitive::<Int64Type>();
            assert_eq!(column.value(row), number);
        }
        let received = batch.column(3).as_primitive::<TimestampNanosecondType>();
        assert_eq!(received.value(row), number);
        assert_eq!(positions[row], sequence);
        listed.push(ListedRow { tenant, sequence });
    }
    assert_eq!(listed.len(), batch.num_rows(), "each row stands in a run");
    listed
}

fn all_rows(pages: &[StateTablePage]) -> Vec<ListedRow> {
    pages.iter().flat_map(listed_rows).collect()
}

/// The one batch of the one page the table of `section` takes, with every row it has.
async fn whole_table(node: &TableNode, section: ProcessorStateSection) -> RecordBatch {
    let pages = node
        .section_pages(section, &section_columns(section), usize::MAX)
        .await;
    let [page] = pages.as_slice() else {
        panic!("a small table takes one page");
    };
    let [batch] = page.batches.as_slice() else {
        panic!("a page its owner keeps stands in one batch");
    };
    batch.clone()
}

/// The columns of the table of `section`, as a reader's coordinator declares them.
fn section_columns(section: ProcessorStateSection) -> Vec<SchemaField> {
    match section {
        ProcessorStateSection::Keys => SeenOrders::columns().to_vec(),
        ProcessorStateSection::Rows => LatencyWindows::row_columns().to_vec(),
        _ => section.metadata_fields(),
    }
}

/// A read of keys goes on behind the key it listed last, although the deduplicator has forgotten
/// that key and learned another since. A key past its time is not listed, even while its branch
/// still keeps it, and a branch that published nothing yet lists nothing.
#[nervix_primitives::test]
async fn a_read_of_keys_goes_on_while_a_deduplicator_learns_and_forgets() {
    let orders = SeenOrders::of_tenants(["acme", "beta", "gamma"]);
    let seen = |number, minutes| SeenOrder {
        number,
        note: None,
        seen_at: orders.ago(minutes),
    };
    // Numbers this large tell a key from its neighbour only in its own type.
    let past = seen(u64::MAX - 3, 90);
    let first = seen(u64::MAX - 2, 50);
    let kept = [seen(u64::MAX - 1, 40), seen(u64::MAX, 30)];
    let [second, third] = kept.clone();
    let acme = [past, first.clone(), second.clone(), third.clone()];
    orders.remember("acme", &acme);
    let beta = [seen(7, 10)];
    orders.remember("beta", &beta);

    let table = orders.node.section(ProcessorStateSection::Keys);
    let mut read = orders.node.read(&table, &layout(&SeenOrders::columns()));
    read.bounds.rows = NonZeroUsize::MIN;
    let page = orders.node.next_page(&mut read).await;
    assert_eq!(listed_orders(&page), of_tenant("acme", &[first]));

    let learned = seen(1, 5);
    orders.remember("acme", &[second.clone(), third.clone(), learned.clone()]);
    read.bounds.rows = NonZeroUsize::MAX;
    let executor = orders.node.runtime.inspection_executor();
    let rest = orders.node.page(executor, &read).await;
    assert_eq!(rest.reached, StateTableReach::End);
    let mut expected = of_tenant("acme", &[second, third, learned]);
    expected.extend(of_tenant("beta", &beta));
    assert_eq!(listed_orders(&rest), expected);
}

/// A domain that was started again at an earlier time stamps a key with a time before that of the
/// key ahead of it. The branch forgets it after the one ahead of it all the same, so a read still
/// lists it, by its own time.
#[nervix_primitives::test]
async fn a_key_seen_earlier_than_the_one_ahead_of_it_is_listed_by_its_own_time() {
    let orders = SeenOrders::of_tenants(["acme"]);
    let ahead = orders.ago(50);
    let latest = orders.ago(20);
    let times = [ahead, ahead, orders.ago(80), orders.ago(55), latest];
    let mut number = 0;
    let acme = times.map(|seen_at| {
        number += 1;
        SeenOrder {
            number,
            note: Some(format!("order {number}")),
            seen_at,
        }
    });
    orders.remember("acme", &acme);

    let columns = SeenOrders::columns();
    let whole = orders
        .node
        .section_pages(ProcessorStateSection::Keys, &columns, usize::MAX)
        .await;
    let listed = all_orders(&whole);
    let [first, second, third, fourth, fifth] = acme;
    let mut expected = [third, fourth, first, second, fifth];
    if listed[2].order.number == 2 {
        // Which of two keys seen at one time comes first is for their digests to say.
        expected.swap(2, 3);
    }
    assert_eq!(listed, of_tenant("acme", &expected));
    let positions = key_positions(&whole);
    assert!(positions.is_sorted_by(|position, next| position < next));
    for rows in 1..=6 {
        let pages = orders
            .node
            .section_pages(ProcessorStateSection::Keys, &columns, rows)
            .await;
        assert_eq!(all_orders(&pages), listed);
        assert_eq!(key_positions(&pages), positions);
    }
    let counts = orders
        .node
        .count()
        .await
        .assured("the unit runs and has restored");
    assert_eq!((counts.branches, counts.rows), (1, 5));
}

/// The keys a branch saw at one time keep their places when some of them go, the one a read listed
/// last included.
#[nervix_primitives::test]
async fn a_key_keeps_its_place_when_others_of_its_time_go() {
    let orders = SeenOrders::of_tenants(["acme"]);
    let seen_at = orders.ago(10);
    let mut acme = Vec::new();
    for number in 1..=9 {
        acme.push(SeenOrder {
            number,
            note: None,
            seen_at,
        });
    }
    orders.remember("acme", &acme);
    let columns = SeenOrders::columns();
    let whole = orders
        .node
        .section_pages(ProcessorStateSection::Keys, &columns, usize::MAX)
        .await;
    let whole = all_orders(&whole);
    assert_eq!(whole.len(), acme.len());

    let table = orders.node.section(ProcessorStateSection::Keys);
    let mut read = orders.node.read(&table, &layout(&columns));
    read.bounds.rows = nonzero!(3_usize);
    let page = orders.node.next_page(&mut read).await;
    assert_eq!(listed_orders(&page), whole[..3]);

    let gone = [&whole[0], &whole[2], &whole[3]].map(|listed| listed.order.number);
    acme.retain(|order| !gone.contains(&order.number));
    orders.remember("acme", &acme);
    read.bounds.rows = NonZeroUsize::MAX;
    let executor = orders.node.runtime.inspection_executor();
    let rest = orders.node.page(executor, &read).await;
    assert_eq!(rest.reached, StateTableReach::End);
    assert_eq!(listed_orders(&rest), whole[4..]);
}

/// A read of a window goes on behind the row it listed last, although the window has let that row
/// go and taken others since.
#[nervix_primitives::test]
async fn a_read_of_rows_goes_on_while_a_window_slides() {
    let windows = LatencyWindows::of_tenants(["acme", "beta", "gamma"]);
    windows.retain("acme", 5..8, 1);
    windows.retain("beta", 1..3, 1);
    // The window of gamma has ended, and none has begun since.
    windows.state(Some(tenant("gamma"))).publish(None);

    let table = windows.node.section(ProcessorStateSection::Rows);
    let mut read = windows
        .node
        .read(&table, &layout(&LatencyWindows::row_columns()));
    read.bounds.rows = nonzero!(2_usize);
    let page = windows.node.next_page(&mut read).await;
    assert_eq!(listed_rows(&page), retained("acme", [5, 6]));

    windows.retain("acme", 7..10, 1);
    read.bounds.rows = NonZeroUsize::MAX;
    let executor = windows.node.runtime.inspection_executor();
    let rest = windows.node.page(executor, &read).await;
    assert_eq!(rest.reached, StateTableReach::End);
    let mut expected = retained("acme", 7..10);
    expected.extend(retained("beta", 1..3));
    assert_eq!(listed_rows(&rest), expected);
}

/// How a branch publishes its window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Form {
    /// The branch published the rows it works on.
    Live,
    /// The branch has not continued from its checkpoint yet.
    Sealed,
    /// The branch has continued from its checkpoint, and published nothing since.
    Restored,
}

impl Form {
    async fn publish(self, windows: &LatencyWindows, window: WindowProcessorStateSnapshot) {
        let published = match self {
            Self::Live => WindowPublishedSnapshot::Live(window),
            Self::Sealed => WindowPublishedSnapshot::Sealed(windows.seal(&window).await),
            Self::Restored => {
                // Nothing can open this checkpoint, so whoever reads the window reads its rows.
                let mut sealed = SealedWindowSnapshot::new(b"unreadable".to_vec(), None);
                sealed.restored = Some(window);
                WindowPublishedSnapshot::Sealed(sealed)
            }
        };
        let state = windows.state(Some(tenant("acme")));
        state.publish(Some(published));
    }
}

/// A window says the same about itself whether its branch published it live, keeps it sealed, or
/// has continued from the sealed copy. A page opens a sealed window itself, and reads the rows of a
/// branch that has them.
#[nervix_primitives::test]
async fn a_window_says_the_same_live_sealed_and_restored() {
    for form in [Form::Live, Form::Sealed, Form::Restored] {
        let windows = LatencyWindows::of_tenants(["acme"]);
        let window = windows.window(Some(&tenant("acme")), 5..8, 1);
        let charge = windows.charge(&window);
        form.publish(&windows, window).await;
        let revision = windows
            .state(Some(tenant("acme")))
            .generations
            .load()
            .revision;

        let pages = windows
            .node
            .section_pages(
                ProcessorStateSection::Rows,
                &LatencyWindows::row_columns(),
                2,
            )
            .await;
        assert_eq!(all_rows(&pages), retained("acme", 5..8), "{form:?}");

        let header = whole_table(&windows.node, ProcessorStateSection::Header).await;
        assert_eq!(header.num_rows(), 1, "{form:?}");
        let number = |column: usize| header.column(column).as_primitive::<UInt64Type>().value(0);
        assert_eq!(number(0), revision, "{form:?}");
        assert_eq!(number(1), 3, "a {form:?} window tells how many rows it has");
        assert_eq!(number(2), 5, "a {form:?} window tells its first row");
        assert_eq!(
            number(3),
            8,
            "a {form:?} window tells the row it takes next"
        );
        assert_eq!(number(4), INCARNATION, "{form:?}");
        let due_at = header.column(5).as_primitive::<TimestampNanosecondType>();
        assert_eq!(
            Timestamp::from_unix_nanos(due_at.value(0)),
            checked_add_duration_to_timestamp(Timestamp::from_unix_nanos(5), WIDTH),
            "a {form:?} window is due when its first row leaves it"
        );
        // The charge counts how the rows lie in memory, which opening a sealed window decides.
        if form != Form::Sealed {
            assert_eq!(number(6), charge, "a {form:?} window tells its charge");
        }

        let structures = whole_table(&windows.node, ProcessorStateSection::Accumulators).await;
        let indexes = structures.column(0).as_primitive::<UInt32Type>();
        assert_eq!(indexes.values(), &[0, 1], "{form:?}");
        let kinds = structures.column(1).as_string::<i32>();
        assert_eq!([kinds.value(0), kinds.value(1)], ["counter", "sum"]);
        let counts = structures.column(2).as_primitive::<UInt64Type>();
        assert_eq!(counts.values(), &[3, 3], "every row counts in both");
    }
}

/// A window whose rows belong to another branch is damaged, and none of its tables shows it as if
/// it were whole.
#[nervix_primitives::test]
async fn a_window_with_the_rows_of_another_branch_fails_the_page() {
    let windows = LatencyWindows::of_tenants(["acme"]);
    let foreign = windows.window(Some(&tenant("beta")), 5..8, 1);
    Form::Live.publish(&windows, foreign).await;
    for section in [
        ProcessorStateSection::Rows,
        ProcessorStateSection::Header,
        ProcessorStateSection::Accumulators,
    ] {
        let refused = windows
            .node
            .section_refusal(section, &section_columns(section))
            .await;
        assert!(
            matches!(refused.current_context(), ProcessorStatePageError::Columns),
            "the table of {section:?} is refused, found {refused:?}"
        );
    }
    let refused = windows.node.count().await.err();
    let refused = refused.assured("nothing tells whose rows these are");
    assert!(matches!(
        refused.current_context(),
        ProcessorStatePageError::Columns
    ));
}

/// A window with enough bytes in each of its rows that opening it takes some of each class.
async fn sealed_window(
    windows: &LatencyWindows,
) -> StdArc<Generation<Option<WindowPublishedSnapshot>>> {
    let window = windows.window(None, 0..8, 16 * 1024);
    StdArc::new(Generation {
        owner_bytes: 0,
        _private: None,
        revision: 1,
        value: Some(WindowPublishedSnapshot::Sealed(windows.seal(&window).await)),
    })
}

fn sealed_bytes(generation: &Generation<Option<WindowPublishedSnapshot>>) -> &[u8] {
    match &generation.value {
        Some(WindowPublishedSnapshot::Sealed(sealed)) => sealed.bytes(),
        published => panic!("the fixture sealed the window, not {published:?}"),
    }
}

/// What opening the window of `generation` takes on `executor`.
async fn opening_need(
    executor: &Executor,
    generation: &Generation<Option<WindowPublishedSnapshot>>,
    schemas: &WindowSnapshotSchemas<'_>,
) -> WindowOpeningNeed {
    let payload = sealed_bytes(generation);
    let (_, admitted) = WindowCheckpointLayout::open_owned(executor, payload.to_vec(), |sealed| {
        Some(sealed.as_slice())
    })
    .await
    .assured("the fixture's window has a layout");
    let admitted = admitted.assured("the fixture's window has a lifetime");
    WindowOpeningNeed::of(payload, executor, schemas, &admitted.layout)
        .assured("the fixture's window declares its opening")
}

/// An optional window opens only when its retained rows fit State Read and its metadata and
/// decoding fit Data and the Completion Extra together. One byte short leaves it sealed.
#[nervix_primitives::test]
async fn a_window_the_page_can_go_without_opens_only_within_free_memory() {
    let windows = LatencyWindows::unparametrized(Runtime::default());
    let executor = windows.node.runtime.inspection_executor();
    let generation = sealed_window(&windows).await;
    let input = windows.input.arrow_schema();
    let arguments = WindowArgumentColumns::snapshot_schema(&windows.plan);
    let schemas = WindowSnapshotSchemas {
        input: &input,
        arguments: &arguments,
    };
    let need = opening_need(executor, &generation, &schemas).await;
    let length =
        u64::try_from(sealed_bytes(&generation).len()).assured("a sealed window's length fits u64");
    let metadata = WindowCheckpointLayout::metadata_share(length)
        .assured("a small window takes little metadata");
    let working = metadata + need.working;
    let idle_data = executor.data_memory().total_bytes;
    let idle_read = executor.reserved(MemoryClass::StateRead);
    let free = executor.data_memory().available_bytes(DataKind::Completion);

    for (kept, opening) in [(need.kept - 1, working), (need.kept, working - 1)] {
        let held_read = hold_all_but(executor, MemoryClass::StateRead, kept);
        let held_data = executor
            .try_reserve(DataKind::Completion, free - opening)
            .assured("the test leaves the specified opening room");
        let opened = try_open_sealed_window(executor, generation.clone(), schemas)
            .await
            .assured("a window without its memory is no failure");
        assert!(opened.is_none(), "read room {kept}, opening room {opening}");
        drop((held_read, held_data));
        assert_eq!(executor.reserved(MemoryClass::StateRead), idle_read);
        assert_eq!(executor.data_memory().total_bytes, idle_data);
    }
    let held_read = hold_all_but(executor, MemoryClass::StateRead, need.kept);
    let held_data = executor
        .try_reserve(DataKind::Completion, free - working)
        .assured("the test leaves exactly room for the metadata and decoding");
    let opened = try_open_sealed_window(executor, generation.clone(), schemas)
        .await
        .assured("the window opens")
        .assured("everything its opening needs is free");
    assert_eq!(opened.snapshot.entries.len(), 8);
    drop((opened, held_read, held_data));
    assert_eq!(executor.reserved(MemoryClass::StateRead), idle_read);
    assert_eq!(executor.data_memory().total_bytes, idle_data);
}

/// A page waits for the room a sealed window needs, within a larger share if its own lacks it. Only
/// a window the whole class could not hold is an answer of its own, and the page has it at once.
#[nervix_primitives::test]
async fn a_sealed_window_is_too_large_for_a_page_only_when_its_class_could_never_hold_it() {
    let windows = LatencyWindows::unparametrized(Runtime::default());
    let executor = windows.node.runtime.inspection_executor();
    let generation = sealed_window(&windows).await;
    let input = windows.input.arrow_schema();
    let arguments = WindowArgumentColumns::snapshot_schema(&windows.plan);
    let schemas = WindowSnapshotSchemas {
        input: &input,
        arguments: &arguments,
    };
    // The window's opening admits what its sections declare at once, and its opened rows keep no
    // more than that.
    let WindowOpeningNeed { kept, .. } = opening_need(executor, &generation, &schemas).await;
    let opened = open_sealed_window(executor, generation.clone(), schemas)
        .await
        .assured("the default class holds the window");
    assert!(executor.memory(MemoryClass::StateRead).reserved_bytes <= kept);
    drop(opened);

    for (capacity, too_large) in [(kept, false), (kept - 1, true)] {
        let executor = Executor::new(ExecutionConfig {
            budgets: MemoryBudgets {
                state_read: ByteUnit::Byte(capacity),
                ..MemoryBudgets::default()
            },
            limits: OperationLimits {
                relay_encoded_bytes: ByteUnit::Kibibyte(1),
                relay_decoded_bytes: ByteUnit::Kibibyte(1),
                relay_scratch_bytes: ByteUnit::Kibibyte(1),
                ..OperationLimits::default()
            },
            ..ExecutionConfig::default()
        })
        .assured("a state-read class above two small relay operations is valid");
        let generation = &generation;
        let opened = executor
            .within_allowance(MemoryClass::StateRead, 0, |state_read| async move {
                state_read
                    .within_allowance(MemoryClass::Commands, 0, |share| async move {
                        open_sealed_window(&share, generation.clone(), schemas).await
                    })
                    .await
                    .assured("the class holds the window's metadata")
            })
            .await
            .assured("no share larger than the class is asked for");
        match opened {
            Ok(window) => {
                assert!(
                    !too_large,
                    "a class of {capacity} bytes opened a window that keeps {kept}"
                );
                drop(window);
            }
            Err(failure) => assert!(
                too_large && matches!(failure.current_context(), ProcessorStatePageError::TooLarge),
                "a class of {capacity} bytes and a window that keeps {kept}: {failure:?}"
            ),
        }
        assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
    }
}

/// A page reads on past sealed windows for as long as the node has room to open them beside those
/// it already reads. It ends before the first one without, and the next page begins there.
#[nervix_primitives::test]
async fn a_page_opens_the_sealed_windows_the_node_has_room_for() {
    let tenants = ["acme", "beta", "zeta"];
    let windows = LatencyWindows::of_tenants(tenants);
    let executor = windows.node.runtime.inspection_executor();
    let input = windows.input.arrow_schema();
    let arguments = WindowArgumentColumns::snapshot_schema(&windows.plan);
    let schemas = WindowSnapshotSchemas {
        input: &input,
        arguments: &arguments,
    };
    let mut one_window = 0;
    let mut expected = Vec::new();
    for name in tenants {
        let window = windows.window(Some(&tenant(name)), 5..8, 1);
        let sealed = windows.seal(&window).await;
        let length = u64::try_from(sealed.bytes().len()).assured("a small window has a length");
        let metadata = WindowCheckpointLayout::metadata_share(length)
            .assured("a small window takes little metadata");
        let state = windows.state(Some(tenant(name)));
        state.publish(Some(WindowPublishedSnapshot::Sealed(sealed)));
        let opened = opening_need(executor, &state.generations.load(), &schemas).await;
        one_window = one_window.max(metadata + opened.working);
        expected.extend(retained(name, 5..8));
    }

    let columns = LatencyWindows::row_columns();
    let read = windows
        .node
        .section_pages(ProcessorStateSection::Rows, &columns, usize::MAX);
    let pages = read.await;
    assert_eq!(all_rows(&pages), expected);
    assert_eq!(pages.len(), 1, "an idle node opens all three for one page");
    drop(pages);

    let free = executor.data_memory().available_bytes(DataKind::Completion);
    let _held = executor
        .try_reserve(DataKind::Completion, free - one_window)
        .assured("the test leaves just enough room to open one window");
    let read = windows
        .node
        .section_pages(ProcessorStateSection::Rows, &columns, usize::MAX);
    let pages = read.await;
    assert_eq!(all_rows(&pages), expected);
    assert_eq!(pages.len(), 3, "each page has room for one opened window");
}

/// Rows that the bulk memory cannot hold together arrive in several pages, each with at least one
/// row, and every row arrives once and in order.
#[nervix_primitives::test]
async fn rows_beyond_the_bulk_memory_arrive_page_after_page() {
    const WIDTH: usize = 1024 * 1024;
    let windows = LatencyWindows::unparametrized(Runtime::default());
    let executor = windows.node.runtime.inspection_executor();
    let capacity = executor.memory(MemoryClass::Commands).capacity_bytes;
    let width = u64::try_from(WIDTH).assured("a payload's length fits u64");
    let held = capacity / width + 8;
    let window = windows.window(None, 0..held, WIDTH);
    let state = windows.state(None);
    state.publish(Some(WindowPublishedSnapshot::Live(window)));
    let table = windows.node.section(ProcessorStateSection::Rows);
    let read = windows
        .node
        .read(&table, &layout(&LatencyWindows::row_columns()));
    let pages = read_to_end(read, async |read| {
        let mut page = windows.node.page_within(executor, 1, read).await;
        // The reader is done with a page before it asks for the next one.
        page.memory = None;
        page
    })
    .await;
    assert!(pages.len() > 1, "no page holds more than the class does");
    let mut sequences = Vec::new();
    for page in &pages {
        let StateTableRowPositions::Sequences(listed) = &page.positions else {
            panic!("a retained row stands at the number its window gave it");
        };
        assert!(!listed.is_empty(), "every page brings the read further");
        sequences.extend(listed.iter().copied());
    }
    assert_eq!(sequences, (0..held).collect::<Vec<_>>());
}

/// One table of a node, and how many rows it has.
struct KeptTable {
    section: ProcessorStateSection,
    rows: usize,
    /// How many of its bytes are the texts a test chose the length of.
    texts: usize,
}

/// A deduplicator and a window processor that keep three rows with texts of `width` bytes in each
/// of two branches, and every table of both.
fn kept(width: usize) -> [(TableNode, Vec<KeptTable>); 2] {
    let names = ["acme", "beta"];
    let orders = SeenOrders::of_tenants(names);
    let windows = LatencyWindows::of_tenants(names);
    for name in names {
        let mut remembered = Vec::new();
        for number in 0..3 {
            remembered.push(SeenOrder {
                number,
                note: Some("n".repeat(width)),
                seen_at: orders.ago(10),
            });
        }
        orders.remember(name, &remembered);
        windows.retain(name, 0..3, width);
    }
    let table = |section, rows, texts| KeptTable {
        section,
        rows,
        texts,
    };
    [
        (
            orders.node,
            vec![table(ProcessorStateSection::Keys, 6, 6 * width)],
        ),
        (
            windows.node,
            vec![
                table(ProcessorStateSection::Rows, 6, 6 * width),
                table(ProcessorStateSection::Header, 2, 0),
                table(ProcessorStateSection::Accumulators, 4, 0),
            ],
        ),
    ]
}

/// A page is charged what its columns allocate and little more, so it neither holds memory nobody
/// counted nor ends early for memory it does not need.
#[nervix_primitives::test]
async fn a_page_is_charged_what_its_rows_allocate() {
    for (node, tables) in kept(64 * 1024) {
        for kept in tables {
            let table = node.section(kept.section);
            let read = node.read(&table, &layout(&section_columns(kept.section)));
            let (page, charged) = node.charged_page(&read).await;
            let [batch] = page.batches.as_slice() else {
                panic!("a page its owner keeps stands in one batch");
            };
            assert_eq!(batch.num_rows(), kept.rows);
            page_memory::assert_buffers(batch.columns().iter(), charged);
            if kept.texts > 0 {
                let texts = u64::try_from(kept.texts).assured("a few texts have a length");
                assert!(
                    charged < texts + texts / 10,
                    "a page of {texts} bytes of text is charged {charged}"
                );
            }
        }
    }
}

/// A page for another node encodes its reply from what it set aside while it took its rows, so it
/// never waits for memory it holds itself.
#[nervix_primitives::test]
async fn a_page_for_another_node_is_encoded_from_what_it_set_aside() {
    // Small rows are mostly numbers and times, long ones mostly text.
    for width in [1, 64 * 1024] {
        for (node, tables) in kept(width) {
            for kept in tables {
                let table = node.section(kept.section);
                let read = node.read(&table, &layout(&section_columns(kept.section)));
                assert_eq!(node.rows_sent_alone(read).await, kept.rows);
            }
        }
    }
}

/// A unit that still restores its branches does not know all it keeps yet. It refuses a page and a
/// count then, instead of leaving out what it has not come to.
#[nervix_primitives::test]
async fn a_unit_still_restoring_its_branches_refuses_pages_and_counts() {
    for (node, tables) in kept(1) {
        node.restore.send_replace(UnitRestore::Pending);
        let mut refusals = Vec::new();
        for kept in &tables {
            let columns = section_columns(kept.section);
            refusals.push(node.section_refusal(kept.section, &columns).await);
        }
        let refused = node.count().await.err();
        refusals.push(refused.assured("a unit that still restores cannot tell what it keeps"));
        for refused in refusals {
            assert!(
                matches!(
                    refused.current_context(),
                    ProcessorStatePageError::Unrestored
                ),
                "found {refused:?}"
            );
        }

        node.restore.send_replace(UnitRestore::Finished);
        for kept in tables {
            let rows = whole_table(&node, kept.section).await.num_rows();
            assert_eq!(rows, kept.rows);
        }
        let counts = node.count().await.assured("the unit has restored");
        assert_eq!((counts.branches, counts.rows), (2, 6));
    }
}

#[nervix_primitives::test]
async fn a_table_the_processor_does_not_keep_is_refused() {
    let [(orders, _), (windows, _)] = kept(1);
    for (node, section) in [
        (&orders, ProcessorStateSection::Rows),
        (&orders, ProcessorStateSection::Header),
        (&windows, ProcessorStateSection::Keys),
        (&windows, ProcessorStateSection::Pending),
    ] {
        let refused = node
            .section_refusal(section, &section_columns(section))
            .await;
        assert!(
            matches!(
                refused.current_context(),
                ProcessorStatePageError::NoSuchTable
            ),
            "the table of {section:?} is refused, found {refused:?}"
        );
    }
}

/// A count of keys leaves out those past their time, which none of its pages lists, and still
/// counts the memory they take until their branch lets go of them.
#[nervix_primitives::test]
async fn a_count_of_keys_leaves_out_those_past_their_time() {
    let orders = SeenOrders::of_tenants(["acme", "beta", "gamma"]);
    let seen = |number, note: Option<&str>, minutes| SeenOrder {
        number,
        note: note.map(ToOwned::to_owned),
        seen_at: orders.ago(minutes),
    };
    // The second key was seen before the first, and is forgotten together with it.
    let acme = [
        seen(1, None, 90),
        seen(2, None, 95),
        seen(3, Some("late"), 40),
        seen(4, None, 30),
    ];
    orders.remember("acme", &acme);
    orders.remember("beta", &[seen(5, None, 1)]);

    let counts = orders
        .node
        .count()
        .await
        .assured("the unit runs and has restored");
    assert_eq!((counts.branches, counts.rows), (2, 3));
    // Each key takes its number, its time, and its note or the eight bytes of a missing one.
    let late = u64::try_from("late".len()).assured("a word has a length");
    assert_eq!(counts.bytes, (8 + 8 + late) + 2 * (8 + 8 + 8));
    let pages = orders
        .node
        .section_pages(ProcessorStateSection::Keys, &SeenOrders::columns(), 2)
        .await;
    assert_eq!(all_orders(&pages).len(), 3);

    let mut private_bytes = 0;
    for name in ["acme", "beta"] {
        let placement = orders
            .node
            .placement(RuntimeStateKind::Deduplicator, Some(tenant(name)));
        let state = orders
            .node
            .runtime
            .replicated_deduplicator_state(placement)
            .assured("the branch has its state");
        let published = state.generations.load();
        private_bytes += published.index_bytes();
        for key in &published.value.keys {
            private_bytes += key.key.state_allocation_bytes();
        }
    }
    let memory = counts
        .resident_memory
        .assured("a published count measures memory");
    assert_eq!(memory.private_bytes, private_bytes);
    assert_eq!(memory.shared_input_bytes, 0);
}

/// A count takes every window as its branch published it, live, sealed or restored. A branch whose
/// window has ended and one that has published none yet hold nothing.
#[nervix_primitives::test]
async fn a_count_takes_every_window_as_its_branch_published_it() {
    let windows = LatencyWindows::of_tenants(["acme", "beta", "delta", "gamma", "zeta"]);
    windows.retain("acme", 5..8, 1);
    let sealed = windows.window(Some(&tenant("beta")), 1..3, 1);
    let sealed = windows.seal(&sealed).await;
    windows
        .state(Some(tenant("beta")))
        .publish(Some(WindowPublishedSnapshot::Sealed(sealed)));
    let mut restored = SealedWindowSnapshot::new(b"unreadable".to_vec(), None);
    restored.restored = Some(windows.window(Some(&tenant("delta")), 9..10, 1));
    windows
        .state(Some(tenant("delta")))
        .publish(Some(WindowPublishedSnapshot::Sealed(restored)));
    windows.state(Some(tenant("gamma"))).publish(None);

    let input = windows.input.arrow_schema();
    let arguments = WindowArgumentColumns::snapshot_schema(&windows.plan);
    let schemas = WindowSnapshotSchemas {
        input: &input,
        arguments: &arguments,
    };
    let executor = windows.node.runtime.inspection_executor();
    let mut bytes = 0;
    let mut memory = StateMemoryMeasure::default();
    for name in ["acme", "beta", "delta"] {
        let published = windows.state(Some(tenant(name))).generations.load();
        published.measure_memory(&mut memory);
        let window = published.value.as_ref().assured("the branch has a window");
        bytes += match window.rows() {
            Some(rows) => windows.charge(rows),
            None => {
                let opened = open_sealed_window(executor, published.clone(), schemas)
                    .await
                    .assured("the sealed window opens");
                windows.charge(&opened.snapshot)
            }
        };
    }
    let counts = windows
        .node
        .count()
        .await
        .assured("the unit runs and has restored");
    assert_eq!((counts.branches, counts.rows), (3, 6));
    assert_eq!(counts.bytes, bytes);
    assert_eq!(counts.resident_memory, Some(memory.report()));
}

/// A condition reads the columns the processor keeps and those its table adds.
#[nervix_primitives::test]
async fn a_condition_reads_every_kind_of_column() {
    let orders = SeenOrders::of_tenants(["acme", "beta"]);
    let seen = |number, note: Option<&str>| SeenOrder {
        number,
        note: note.map(ToOwned::to_owned),
        seen_at: orders.ago(10),
    };
    orders.remember("acme", &[seen(1, None), seen(2, Some("late"))]);
    orders.remember("beta", &[seen(1, Some("late")), seen(3, None)]);
    let windows = LatencyWindows::of_tenants(["acme", "beta"]);
    windows.retain("acme", 5..9, 1);
    windows.retain("beta", 1..3, 1);

    for (node, section, condition, rows) in [
        (
            &orders.node,
            ProcessorStateSection::Keys,
            "is_null(state.note) AND state.number > 1",
            1,
        ),
        (
            &orders.node,
            ProcessorStateSection::Keys,
            "state.seen_at > PARSE::<DATETIME>('1970-01-01T00:00:00Z')",
            4,
        ),
        (
            &windows.node,
            ProcessorStateSection::Rows,
            "state.latency < 8 AND state.sequence >= 6",
            2,
        ),
        (
            &windows.node,
            ProcessorStateSection::Rows,
            "state.argument_1 != 6 AND state.payload = 'w' AND state.received_at < \
             PARSE::<DATETIME>('1970-01-01T00:00:00.000000007Z')",
            3,
        ),
        (
            &windows.node,
            ProcessorStateSection::Header,
            "state.next_sequence > 3 AND NOT is_null(state.due_at)",
            1,
        ),
        (
            &windows.node,
            ProcessorStateSection::Accumulators,
            "state.kind = 'sum' AND state.count = 4 AND state.structure = 1",
            1,
        ),
    ] {
        let columns = section_columns(section);
        let table = node.section(section);
        let mut read = node.read(&table, &layout(&columns));
        read.condition = Some(node.condition(condition, &columns));
        let pages = node.pages(node.runtime.inspection_executor(), read).await;
        let mut selected = 0;
        for page in &pages {
            selected += page
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>();
        }
        assert_eq!(selected, rows, "{condition}");
    }
}
