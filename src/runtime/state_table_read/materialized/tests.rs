//! What the table of a materialized relay shows, and what its rows are charged.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** That a page finds a unit's records in the state installed for the unit or for each
//!   branch, or else in the copy stored last, that a record shows once the relay's task applied
//!   it, the columns a relay adds to its records, and the memory of a row.
//! - **Depends on.** The page reader, its fixtures, the relay's fan-out and its state task.
//! - **Must not know.** How a page walks its branches and where it ends, which the page driver's
//!   tests own.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{num::NonZeroUsize, time::Duration};

use arrow_array::{Array as _, cast::AsArray as _, types::TimestampNanosecondType};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckMode, ParseAsType, SchemaField, StateTableBranchPosition, StateTableReach, StateTableRef,
    StateTableRowPositions, Unit,
};
use nervix_primitives::{sync::watch, time::timeout};

use super::{
    super::{
        RemoteStateTableReply, StateTableReply,
        fixtures::{
            RecordedRelay, TableNode, column, hold_bulk_but, layout, persistent_runtime, tenant,
            tenant_of, text_record, text_schema,
        },
    },
    *,
};
use crate::{
    runtime::{
        RelayBoundaryFanout, RelayBoundaryServices, RelayPartitioning, RelayRecordBatch,
        RelayRuntimeFanIn, RelayStateTaskSpec, TaskStopWait,
        state_inspection_exchange::stream_state_table_page,
    },
    runtime_ack::{AckRootTracker, AckSet},
    runtime_schema::{RuntimeRecordMetadata, RuntimeValue},
};

/// How long anything a test waits for may take on a busy host.
const PATIENCE: Duration = Duration::from_secs(30);

/// The columns of the table: the relay's own, then the two it adds.
fn columns() -> [SchemaField; 3] {
    [
        column("payload", ParseAsType::String),
        column("ingested_at_low_watermark", ParseAsType::Datetime),
        column("ingested_at_high_watermark", ParseAsType::Datetime),
    ]
}

/// One record as the table lists it.
#[derive(Debug, PartialEq, Eq)]
struct ListedRecord {
    tenant: String,
    payload: String,
    low: Timestamp,
    high: Timestamp,
}

/// The record a relay without a merged input lists: it was ingested at one instant.
fn record(tenant: &str, payload: &str, at: i64) -> ListedRecord {
    ListedRecord {
        tenant: tenant.to_owned(),
        payload: payload.to_owned(),
        low: Timestamp::from_unix_nanos(at),
        high: Timestamp::from_unix_nanos(at),
    }
}

/// The records of `page`, each with the branch whose run it stands in.
fn listed(page: &StateTablePage) -> Vec<ListedRecord> {
    assert_eq!(page.positions, StateTableRowPositions::OnePerBranch);
    let mut records = Vec::new();
    let Some(batch) = page.batches.first() else {
        return records;
    };
    let payloads = batch.column(0).as_string::<i32>();
    let low = batch.column(1).as_primitive::<TimestampNanosecondType>();
    let high = batch.column(2).as_primitive::<TimestampNanosecondType>();
    for run in &page.runs {
        for _ in 0..run.rows {
            let row = records.len();
            records.push(ListedRecord {
                tenant: tenant_of(run.branch.as_ref()),
                payload: payloads.value(row).to_owned(),
                low: Timestamp::from_unix_nanos(low.value(row)),
                high: Timestamp::from_unix_nanos(high.value(row)),
            });
        }
    }
    assert_eq!(records.len(), batch.num_rows(), "each row stands in a run");
    records
}

fn listed_all(pages: &[StateTablePage]) -> Vec<ListedRecord> {
    pages.iter().flat_map(listed).collect()
}

/// The page of one record that follows `after`.
async fn next_record(
    relay: &RecordedRelay,
    after: Option<StateTableBranchPosition>,
) -> StateTablePage {
    let mut read = relay.node.read(&relay.table, &layout(&columns()));
    read.bounds.rows = 1;
    read.after = after;
    let executor = relay.node.runtime.inspection_executor();
    relay.node.page(executor, &read).await
}

/// A record that is there for the whole read is listed once, in the place of its branch. What
/// happens to a record a page already listed changes nothing for the pages after it, and one that
/// begins behind the reader's position is not listed any more.
#[nervix_primitives::test]
async fn a_read_goes_on_by_key_while_the_records_change() {
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::Relay,
        "events",
        ["acme", "beta", "delta", "gamma", "omega"],
    );
    let mut relay = RecordedRelay::of(node, &text_schema());
    for (at, tenant) in (1..).zip(["gamma", "beta", "delta"]) {
        relay.record(Some(tenant), text_record("first", at)).await;
    }

    let mut page = next_record(&relay, None).await;
    let mut records = listed(&page);
    assert_eq!(records, [record("beta", "first", 2)]);

    relay.record(Some("beta"), text_record("again", 10)).await;
    relay.record(Some("acme"), text_record("behind", 11)).await;
    relay.forget("delta");
    relay.record(Some("omega"), text_record("ahead", 12)).await;
    relay.record(Some("gamma"), text_record("again", 13)).await;
    while let StateTableReach::Branch(reached) = page
        .reached
        .assured("a page with time to spare examines something")
    {
        nervix_primitives::task::consume_budget().await;
        page = next_record(&relay, Some(reached)).await;
        records.extend(listed(&page));
    }
    assert_eq!(
        records,
        [
            record("beta", "first", 2),
            record("gamma", "again", 13),
            record("omega", "ahead", 12),
        ]
    );
}

/// A relay that joins two inputs keeps the oldest and the newest instant of what it read, and its
/// table shows both. Without branches it has one record, and the page that lists it ends there.
#[nervix_primitives::test]
async fn a_relay_without_branches_lists_its_one_record_between_its_two_watermarks() {
    let node = TableNode::unparametrized(Runtime::default(), ModelKind::Relay, "events");
    let mut relay = RecordedRelay::of(node, &text_schema());
    let low = Timestamp::from_unix_nanos(3);
    let high = Timestamp::from_unix_nanos(7);
    let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(low, high);
    relay
        .record(None, text_record("only", 0).with_metadata(metadata))
        .await;

    let read = relay.node.read(&relay.table, &layout(&columns()));
    let executor = relay.node.runtime.inspection_executor();
    let page = relay.node.page(executor, &read).await;
    assert_eq!(page.reached, Some(StateTableReach::End));
    assert_eq!(
        listed(&page),
        [ListedRecord {
            tenant: String::new(),
            payload: "only".to_owned(),
            low,
            high,
        }]
    );
}

/// A graph that no scheduler has placed keeps the record of each branch in a state of its own.
#[nervix_primitives::test]
async fn records_are_found_in_the_states_of_their_branches() {
    let node = TableNode::of_tenants(
        Runtime::default(),
        ModelKind::Relay,
        "events",
        ["acme", "beta", "gamma"],
    );
    let schema = text_schema();
    let mut installed = Vec::new();
    for (at, name) in [(1, "gamma"), (2, "acme")] {
        nervix_primitives::task::consume_budget().await;
        let key = Some(tenant(name));
        let mut records = node.install_records(&schema, key.clone());
        node.runtime
            .apply_materialized_stream_records(&mut records.state, &key, [text_record(name, at)])
            .await
            .assured("the branch's own state takes its record");
        installed.push(records);
    }
    node.route_installed_records(&schema);

    let table = StateTableRef::Relay(RelayName::from(&node.node.identifier));
    let read = node.read(&table, &layout(&columns()));
    let pages = node.pages(node.runtime.inspection_executor(), read).await;
    assert_eq!(
        listed_all(&pages),
        [record("acme", "acme", 2), record("gamma", "gamma", 1)]
    );
}

/// A node that runs no state of the relay, as after its domain stopped, lists the copy it stored
/// last. It has no branch table then, so the copy gives the order of its keys, whatever order it
/// was written in.
#[nervix_primitives::test]
async fn a_stopped_relay_lists_the_records_stored_last_in_the_order_of_their_keys() {
    let directory = tempfile::tempdir().assured("the test host has a temporary directory");
    let node = TableNode::without_partition(
        persistent_runtime(directory.path()),
        ModelKind::Relay,
        "events",
    );
    let stored = [("gamma", 1), ("acme", 2), ("beta", 3)];
    let records = stored.map(|(name, at)| (Some(name), text_record(name, at)));
    node.store_records(&text_schema(), records).await;

    let table = StateTableRef::Relay(RelayName::from(&node.node.identifier));
    let mut read = node.read(&table, &layout(&columns()));
    read.bounds.rows = 1;
    let pages = node.pages(node.runtime.inspection_executor(), read).await;
    assert_eq!(
        listed_all(&pages),
        [
            record("acme", "acme", 2),
            record("beta", "beta", 3),
            record("gamma", "gamma", 1),
        ]
    );
}

/// A condition reads the relay's own columns and the two its table adds.
#[nervix_primitives::test]
async fn a_condition_reads_the_columns_the_table_adds() {
    let tenants = ["acme", "beta", "delta", "gamma"];
    let node = TableNode::of_tenants(Runtime::default(), ModelKind::Relay, "events", tenants);
    let mut relay = RecordedRelay::of(node, &text_schema());
    for (at, tenant) in (1..).zip(tenants) {
        relay.record(Some(tenant), text_record(tenant, at)).await;
    }
    let mut read = relay.node.read(&relay.table, &layout(&columns()));
    read.condition = Some(relay.node.condition(
        "state.ingested_at_low_watermark >= PARSE::<DATETIME>('1970-01-01T00:00:00.000000002Z') \
         AND state.ingested_at_high_watermark < \
         PARSE::<DATETIME>('1970-01-01T00:00:00.000000004Z') AND state.payload != 'beta'",
        &columns(),
    ));
    let executor = relay.node.runtime.inspection_executor();
    let pages = relay.node.pages(executor, read).await;
    assert_eq!(listed_all(&pages), [record("delta", "delta", 3)]);
}

/// A subscriber can have a record before the table shows it: the relay hands every consumer its
/// records at once, and its own task applies them to the state when it gets to them. From then on
/// the table shows them.
#[nervix_primitives::test]
async fn a_record_is_listed_once_the_relays_task_applied_it() {
    let node = TableNode::unparametrized(Runtime::default(), ModelKind::Relay, "events");
    let mut recorded = RecordedRelay::of(node, &text_schema());
    recorded.record(None, text_record("four", 4)).await;
    let RecordedRelay {
        node,
        relay,
        table,
        records,
    } = recorded;
    let shown = async || {
        let read = node.read(&table, &layout(&columns()));
        let executor = node.runtime.inspection_executor();
        listed(&node.page(executor, &read).await)
    };

    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        1,
        0,
        Vec::new(),
        None,
        RelayPartitioning::Whole,
        Arc::new(AckRootTracker::default()),
    );
    let mut subscription = services.subscription_receiver();
    let materializer = services
        .fanout
        .runtime_consumer_receiver_for_mode(AckMode::Attached);
    let row = text_record("five", 5);
    let batch = RelayRecordBatch::single(text_schema(), None, row, AckSet::empty())
        .assured("one valid row forms a relay batch");
    services
        .fanout_owner_batch(
            &node.domain,
            &relay,
            Unit::SINGLE,
            &batch,
            &node.runtime.inner.fault_injection,
            &watch::channel(false).1,
        )
        .await
        .assured("the relay hands the batch to both of its consumers");
    let delivered = timeout(PATIENCE, subscription.recv())
        .await
        .assured("the subscription's queue already holds the batch")
        .assured("the relay still runs");
    let delivered = delivered
        .try_into_messages()
        .assured("the batch holds one valid row");
    assert_eq!(
        delivered[0]
            .record
            .value_at(0)
            .assured("the row has a column"),
        Some(RuntimeValue::String("five".to_owned()))
    );
    assert_eq!(shown().await, [record("", "four", 4)]);

    let task = node.runtime.spawn_relay_state_task(
        &node.domain,
        RelayStateTaskSpec {
            relay: relay.clone(),
            unit: Unit::SINGLE,
            partitioning: RelayPartitioning::Whole,
            state: records.state,
            parametrizer: None,
            receiver: RelayRuntimeFanIn::new(materializer),
            transition: None,
            parked_capacity: 1,
        },
    );
    let stop = task.stop(TaskStopWait::Finish {
        report_after: PATIENCE,
    });
    timeout(PATIENCE, stop)
        .await
        .assured("the task has one batch to apply before it ends")
        .assured("a task that is stopped finishes what it holds");
    assert_eq!(shown().await, [record("", "five", 5)]);
}

/// A page is charged what its columns allocate and little more, so it neither holds memory nobody
/// counted nor ends early for memory it does not need.
#[nervix_primitives::test]
async fn a_page_is_charged_what_its_records_allocate() {
    const BYTES: usize = 64 * 1024;
    let tenants = ["acme", "beta", "gamma"];
    let relay = RecordedRelay::of_texts(Runtime::default(), tenants, BYTES).await;
    let executor = relay.node.runtime.inspection_executor();
    let idle = executor.memory(MemoryClass::Bulk).reserved_bytes;
    let read = relay.node.read(&relay.table, &layout(&columns()));
    let page = relay.node.page(executor, &read).await;
    assert_eq!(listed(&page).len(), tenants.len());
    let charged = executor
        .memory(MemoryClass::Bulk)
        .reserved_bytes
        .checked_sub(idle)
        .assured("the page holds what it was charged");
    let columns = page.batches[0].columns();
    page_memory::assert_buffers(columns.iter(), charged);
    let texts = u64::try_from(tenants.len() * BYTES).assured("three texts have a length");
    assert!(
        charged < texts + texts / 10,
        "a page of {texts} bytes of text is charged {charged}"
    );
}

/// A page for another node encodes its reply from what it set aside while it took its records, so
/// it never waits for memory it holds itself.
#[nervix_primitives::test]
async fn a_page_for_another_node_is_encoded_from_what_it_set_aside() {
    let tenants = ["acme", "beta", "gamma"];
    let relay = RecordedRelay::of_texts(Runtime::default(), tenants, 64 * 1024).await;
    let executor = relay.node.runtime.inspection_executor();
    let mut read = relay.node.read(&relay.table, &layout(&columns()));
    let reply = RemoteStateTableReply::new(executor, u32::MAX, u32::MAX)
        .assured("the default bounds hold a page");
    read.bounds.reply = StateTableReply::Remote(reply);
    let page = relay.node.page(executor, &read).await;
    assert_eq!(listed(&page).len(), tenants.len());

    let _held = hold_bulk_but(executor, 0);
    let sent = stream_state_table_page(executor, Ok(page), u64::MAX);
    let sent = timeout(PATIENCE, sent)
        .await
        .assured("a page never waits for memory it set aside");
    assert!(sent.is_ok(), "the reply is encoded within its own memory");
}
