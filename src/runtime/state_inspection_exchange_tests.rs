//! A page of a state table on its way from the owner of a unit to the node a read asked.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** What a page keeps on its way: its branches, the positions of its rows, how far it
//!   came and every row in order, also when its rows outgrow one snapshot section. What a reader
//!   refuses: a descriptor that disagrees with itself, with the read or with how the rows of the
//!   table stand in their branches, and a body with other columns, rows, bytes or another length
//!   than the table and the descriptor name. And what the two nodes wait for: memory while they
//!   hold none of the page's, and a control permit, but never the data work.
//! - **Depends on.** The page stream and its receiver, the page reader's fixtures and a loopback
//!   connection.
//! - **Must not know.** Which units a read asks, or how pages become a reply.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    num::NonZeroU64,
    pin::{Pin, pin},
};

use arrow_array::{StringArray, UInt64Array};
use arrow_schema::Schema;
use nervix_execution::{ExecutionConfig, OperationLimits};
use nervix_interconnect::{
    ReadStateTablePage, StatePageTime, StateTableCopies, StateTablePageDescriptor,
    StateTablePageRefusal, StateTablePageReply, StateTableRunTransfer, Transport,
};
use nervix_models::{
    BranchKeyPosition, ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName,
    HeldRowPosition, ModelKind, ModelName, NodeRef, ParseAsType, PartitionEpochNumber,
    ProcessorStateSection, RemoteBranchKey, ResolvedParametrizerPartitions, SchemaField,
    SchemaFingerprint, SeenKeyDigest, SeenKeyPosition, StatePartitioning, StateTableBranchPosition,
    StateTableBranchRows, StateTableReach, StateTableRef, StateTableRowPosition,
    StateTableRowPositions, Timestamp, Unit,
};
use nervix_primitives::{
    sync::{Arc, blocking::Mutex},
    time::{Instant, timeout},
};
use ubyte::ByteUnit;

use super::*;
use crate::{
    application::test_fixtures::{test_interconnect, test_teardown_ceiling},
    runtime::{
        BranchKey, FilledCpuPlace, Runtime, domain, named, single_worker_executor,
        state_table_read::{
            StateTablePage, StateTableReply,
            fixtures::{
                PATIENCE, RecordedRelay, column, hold_all_but, layout, row_tenants, tenant,
                text_columns, until_it_waits_for_the_permit, wide_columns,
            },
        },
        test_fixtures::small_bulk_executor,
    },
};

/// The bytes one snapshot section holds on a node whose pages outgrow one.
const NARROW_SECTION: u64 = 64 * 1024;

/// An executor whose snapshot sections hold a few rows.
fn narrow_sections() -> Executor {
    Executor::new(ExecutionConfig {
        limits: OperationLimits {
            snapshot_section_bytes: ByteUnit::Byte(NARROW_SECTION),
            snapshot_header_bytes: ByteUnit::Kibibyte(16),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .assured("the default budgets hold narrower sections than the default ones")
}

/// The committed state the reads of these tests are planned by.
const PLANNED_REVISION: u64 = 7;

/// The read the pages of these tests answer: the first ten rows of a relay, from its first branch.
fn first_rows() -> ReadStateTablePage {
    ReadStateTablePage {
        domain: domain("inspected"),
        table: StateTableRef::Relay(named("events")),
        unit: Unit::SINGLE,
        control_revision: PLANNED_REVISION,
        schema: SchemaFingerprint::from_digest([7; 32]),
        partitioning: StatePartitioning::Partitions {
            epoch: PartitionEpochNumber::FIRST,
            count: ResolvedParametrizerPartitions::ONE,
        },
        copies: StateTableCopies::Held,
        names_every_branch: false,
        where_clause: None,
        after: None,
        until: None,
        max_rows: NonZeroU64::new(10).assured("ten is not zero"),
        max_bytes: u32::MAX,
        preferred_body_bytes: u32::MAX,
        time: StatePageTime {
            examines_for: PATIENCE,
            begins_within: PATIENCE,
        },
        target: ClusterNodeIdentity::new(named("node-1"), ClusterNodeIncarnation::new(1)),
    }
}

/// The table `section` of a processor of `kind`.
fn section_of(kind: ModelKind, section: ProcessorStateSection) -> StateTableRef {
    StateTableRef::Processor {
        processor: NodeRef::new(kind, named::<ModelName>("summary")),
        section,
    }
}

/// The same read of the rows a window retains, of which a branch can have several.
fn first_retained_rows() -> ReadStateTablePage {
    ReadStateTablePage {
        table: section_of(ModelKind::WindowProcessor, ProcessorStateSection::Rows),
        ..first_rows()
    }
}

/// What a reader makes of a page stream: a page, the owner's refusal, or a stream it cannot use.
type Received =
    Result<Result<StateTablePage, StateTablePageRefusal>, Report<StatePageExchangeError>>;

/// What the owner of a unit answers one read with.
struct OwnerAnswer {
    /// Where the memory of the answer comes from.
    executor: Executor,
    page: Result<StateTablePage, StateTablePageRefusal>,
}

/// A node that asks itself for pages over the interconnect, as a reader asks the owner of a unit on
/// another node.
struct Connection {
    transport: Transport,
    node: ClusterNodeName,
    /// What the owner answers the next read with.
    answer: Arc<Mutex<Option<OwnerAnswer>>>,
}

impl Connection {
    async fn open() -> Self {
        let node = named::<ClusterNodeName>("node-1");
        let transport = test_interconnect("test", &node).await;
        transport.register_outbound_target(node.clone(), transport.local_addr().into());
        let answer = Arc::new(Mutex::new(None::<OwnerAnswer>));
        let owner = answer.clone();
        transport
            .register_stream_handler::<ReadStateTablePage, _, _>(move |_context, request| {
                let answer = owner.lock().take();
                async move {
                    let OwnerAnswer { executor, page } =
                        answer.assured("a test gives the owner its answer before it asks");
                    stream_state_table_page(&executor, page, u64::from(request.max_bytes)).await
                }
            })
            .assured("the connection registers its one handler once");
        Self {
            transport,
            node,
            answer,
        }
    }

    /// Asks for `request`, which the owner answers with `answer`, and receives what it sends as a
    /// node whose memory is `reader`.
    async fn carry(
        &self,
        request: &ReadStateTablePage,
        answer: OwnerAnswer,
        reader: &Executor,
        layout: &StdArc<Schema>,
    ) -> Result<StateTablePage, StateTablePageRefusal> {
        *self.answer.lock() = Some(answer);
        let carried = async {
            let stream = self
                .transport
                .request_stream(&self.node, request.clone())
                .await
                .assured("a node reaches itself");
            receive_state_table_page(reader, stream, request, layout, PATIENCE).await
        };
        timeout(PATIENCE, carried)
            .await
            .assured("a page travels at once between nodes that have room for it")
            .assured("a reader understands what a unit's owner sends")
    }
}

/// A relay on the node that owns it, and the connection its pages travel over to a reader.
struct CarriedRelay {
    relay: RecordedRelay,
    connection: Connection,
    reader: Executor,
    layout: StdArc<Schema>,
}

impl CarriedRelay {
    /// A relay on a node whose memory is `owner`, with a text of `bytes` bytes for each of
    /// `tenants`, that a node whose memory is `reader` reads.
    async fn of_texts<'a>(
        owner: Executor,
        reader: Executor,
        tenants: impl IntoIterator<Item = &'a str> + Clone,
        bytes: usize,
    ) -> Self {
        let runtime = Runtime::with_executor(owner);
        let relay = RecordedRelay::of_texts(runtime, tenants, bytes).await;
        Self::over(relay, reader, layout(&text_columns())).await
    }

    /// The pages of `relay`, whose table has the columns of `layout`, read by a node whose memory
    /// is `reader`.
    async fn over(relay: RecordedRelay, reader: Executor, layout: StdArc<Schema>) -> Self {
        Self {
            relay,
            connection: Connection::open().await,
            reader,
            layout,
        }
    }

    fn owner(&self) -> &Executor {
        self.relay.node.runtime.inspection_executor()
    }

    /// The page the owner answers `request` with, of the rows that meet `condition`.
    async fn page(&self, request: &ReadStateTablePage, condition: Option<&str>) -> StateTablePage {
        let node = &self.relay.node;
        let mut read = node.read(&self.relay.table, &self.layout);
        read.names_every_branch = request.names_every_branch;
        read.after = request.after.clone();
        read.condition = condition.map(|condition| node.condition(condition, &text_columns()));
        read.bounds.rows =
            usize::try_from(request.max_rows.get()).assured("a test asks for a few rows");
        let reply = RemoteStateTableReply::new(request.preferred_body_bytes, request.max_bytes);
        read.bounds.reply = StateTableReply::Remote(reply);
        node.page(self.owner(), &read).await
    }

    /// Sends `answer` to the reader that asked for `request`.
    async fn carry(
        &self,
        request: &ReadStateTablePage,
        page: Result<StateTablePage, StateTablePageRefusal>,
    ) -> Result<StateTablePage, StateTablePageRefusal> {
        let answer = OwnerAnswer {
            executor: self.owner().clone(),
            page,
        };
        self.connection
            .carry(request, answer, &self.reader, &self.layout)
            .await
    }

    async fn close(self) {
        self.connection
            .transport
            .shutdown(test_teardown_ceiling())
            .await;
    }
}

/// A reader gets the branches, how far the page came and the rows as the owner read them, page
/// after page. The rows keep their charge on the reader until it drops them, and nothing of the
/// page is left on either node after that.
#[nervix_primitives::test]
async fn a_page_arrives_as_its_owner_read_it() {
    let tenants = ["acme", "beta", "zeta"];
    let owner = Executor::default();
    let carried = CarriedRelay::of_texts(owner.clone(), Executor::default(), tenants, 100).await;
    let idle = owner.memory(MemoryClass::Bulk).available_bytes();
    let mut request = first_rows();
    request.max_rows = NonZeroU64::new(2).assured("two is not zero");

    let page = carried.page(&request, None).await;
    let rows = page.batches.clone();
    let reached = page.reached.clone();
    let arrived = carried
        .carry(&request, Ok(page))
        .await
        .assured("the owner answered with rows");
    assert_eq!(row_tenants(&arrived), ["acme", "beta"]);
    assert_eq!(arrived.positions, StateTableRowPositions::OnePerBranch);
    assert_eq!(arrived.reached, reached);
    assert_eq!(arrived.batches, rows);
    let held = carried.reader.memory(MemoryClass::Bulk).reserved_bytes;
    assert!(
        held > 0,
        "the rows stay charged while the reader holds them"
    );
    drop(arrived);
    let held = carried.reader.memory(MemoryClass::Bulk).reserved_bytes;
    assert_eq!(held, 0, "the reader gives back all the page took");

    let Some(StateTableReach::Branch(reached)) = reached else {
        panic!("a page of two rows leaves the third tenant's behind it");
    };
    request.after = Some(reached);
    let page = carried.page(&request, None).await;
    let arrived = carried
        .carry(&request, Ok(page))
        .await
        .assured("the owner answered with rows");
    assert_eq!(row_tenants(&arrived), ["zeta"]);
    assert_eq!(arrived.reached, Some(StateTableReach::End));

    // The owner's side of the stream ends a moment after the reader has read all of it.
    timeout(PATIENCE, owner.reserve(MemoryClass::Bulk, idle))
        .await
        .assured("a sent page frees the owner's memory")
        .assured("the class had that much room before");
    carried.close().await;
}

/// A page without rows says how far it came, and names the branches it passed over when the reader
/// asked for them. It arrives without a body and without a charge.
#[nervix_primitives::test]
async fn a_page_without_rows_arrives_without_a_body() {
    let tenants = ["acme", "beta"];
    let carried =
        CarriedRelay::of_texts(Executor::default(), Executor::default(), tenants, 100).await;
    let mut request = first_rows();

    let arrived = carried
        .carry(&request, Ok(StateTablePage::unexamined()))
        .await
        .assured("a page that had no time is no refusal");
    assert_eq!(arrived.reached, None);
    assert!(arrived.runs.is_empty());

    let no_record = Some("state.payload = 'q'");
    let page = carried.page(&request, no_record).await;
    let arrived = carried
        .carry(&request, Ok(page))
        .await
        .assured("a page that found nothing is no refusal");
    assert_eq!(arrived.reached, Some(StateTableReach::End));
    assert!(arrived.runs.is_empty());

    request.names_every_branch = true;
    let page = carried.page(&request, no_record).await;
    let arrived = carried
        .carry(&request, Ok(page))
        .await
        .assured("a page that found nothing is no refusal");
    assert_eq!(arrived.reached, Some(StateTableReach::End));
    let mut named = Vec::new();
    for run in &arrived.runs {
        assert_eq!(run.rows, 0);
        named.push(run.branch.clone());
    }
    assert_eq!(named, [Some(tenant("acme")), Some(tenant("beta"))]);
    assert!(arrived.batches.is_empty());
    let held = carried.reader.memory(MemoryClass::Bulk).reserved_bytes;
    assert_eq!(held, 0, "a page without rows holds nothing");
    carried.close().await;
}

/// An owner that had no time to examine anything says so, whatever kind of rows the read asks for.
#[nervix_primitives::test]
async fn a_page_that_examined_nothing_arrives_for_every_table() {
    let connection = Connection::open().await;
    let executor = Executor::default();
    let mut tables = vec![first_rows().table];
    for (kind, section) in [
        (ModelKind::WindowProcessor, ProcessorStateSection::Rows),
        (ModelKind::WindowProcessor, ProcessorStateSection::Header),
        (
            ModelKind::WindowProcessor,
            ProcessorStateSection::Accumulators,
        ),
        (ModelKind::Correlator, ProcessorStateSection::Left),
        (ModelKind::Correlator, ProcessorStateSection::Right),
        (ModelKind::Reorderer, ProcessorStateSection::Pending),
        (ModelKind::Deduplicator, ProcessorStateSection::Keys),
        (ModelKind::Inferencer, ProcessorStateSection::Header),
        (ModelKind::Inferencer, ProcessorStateSection::State),
    ] {
        tables.push(section_of(kind, section));
    }
    for table in tables {
        let request = ReadStateTablePage {
            table,
            ..first_rows()
        };
        let answer = OwnerAnswer {
            executor: executor.clone(),
            page: Ok(StateTablePage::unexamined()),
        };
        let arrived = connection
            .carry(&request, answer, &executor, &layout(&numbered_columns()))
            .await
            .assured("a page that had no time is no refusal");
        assert_eq!(arrived.reached, None);
    }
    connection.transport.shutdown(test_teardown_ceiling()).await;
}

/// The reader learns why an owner answers no page, and which later state outdates its plan.
#[nervix_primitives::test]
async fn an_owners_refusal_arrives_as_that_refusal() {
    let carried =
        CarriedRelay::of_texts(Executor::default(), Executor::default(), ["acme"], 100).await;
    for refusal in [
        StateInspectionRejection::NotReady.into(),
        StateInspectionRejection::OwnerUnavailable.into(),
        StateInspectionRejection::ReplyTooLarge.into(),
        StateTablePageRefusal::Superseded {
            revision: PLANNED_REVISION + 1,
        },
    ] {
        let arrived = carried.carry(&first_rows(), Err(refusal)).await;
        assert_eq!(arrived.err(), Some(refusal));
    }
    carried.close().await;
}

/// Rows that outgrow one snapshot section travel in several bodies, each within the section bound
/// of both nodes, and arrive whole and in order.
#[nervix_primitives::test]
async fn rows_beyond_one_snapshot_section_arrive_whole() {
    let tenants = (0..48)
        .map(|number| format!("tenant-{number:02}"))
        .collect::<Vec<_>>();
    let names = tenants.iter().map(String::as_str);
    // 48 rows of 4 KiB are three times what one section holds.
    let carried =
        CarriedRelay::of_texts(narrow_sections(), narrow_sections(), names, 4 * 1024).await;
    let mut request = first_rows();
    request.max_rows = NonZeroU64::new(48).assured("48 is not zero");
    let page = carried.page(&request, None).await;
    let sent = page.batches.clone();
    let arrived = carried
        .carry(&request, Ok(page))
        .await
        .assured("the owner divides its rows instead of refusing them");
    assert_eq!(row_tenants(&arrived), tenants);
    assert!(arrived.batches.len() > 1, "the rows outgrow one body");
    let together = arrow_select::concat::concat_batches(&carried.layout, &arrived.batches)
        .assured("every body has the columns of the table");
    assert_eq!(vec![together], sent);
    carried.close().await;
}

/// One row cannot be divided, so a row that outgrows a snapshot section is refused.
#[nervix_primitives::test]
async fn a_row_beyond_one_snapshot_section_is_refused_as_too_large() {
    let carried =
        CarriedRelay::of_texts(narrow_sections(), narrow_sections(), ["acme"], 128 * 1024).await;
    let request = first_rows();
    let page = carried.page(&request, None).await;
    let arrived = carried.carry(&request, Ok(page)).await;
    assert_eq!(
        arrived.err(),
        Some(StateInspectionRejection::ReplyTooLarge.into())
    );
    carried.close().await;
}

/// Bodies longer than the reader takes are refused. The refusal is encoded within the memory the
/// page gave back, so it needs no other room on a node that has none.
#[nervix_primitives::test]
async fn rows_beyond_the_bytes_of_the_read_are_refused_as_too_large() {
    let owner = Executor::default();
    let carried = CarriedRelay::of_texts(owner.clone(), Executor::default(), ["acme"], 100).await;
    let mut request = first_rows();
    let page = carried.page(&request, None).await;
    let _held = hold_all_but(&owner, MemoryClass::Bulk, 0);
    request.max_bytes = 10;
    let arrived = carried.carry(&request, Ok(page)).await;
    assert_eq!(
        arrived.err(),
        Some(StateInspectionRejection::ReplyTooLarge.into())
    );
    carried.close().await;
}

/// A body names, measures and aligns every column of its table, and nothing bounds how many a
/// table has. The owner counts what the columns of this one take, so a page that ends because its
/// reader takes no more is never longer than what the reader takes.
#[nervix_primitives::test]
async fn a_full_page_of_a_wide_table_is_within_what_its_reader_takes() {
    const FIELDS: usize = 400;
    let runtime = Runtime::default();
    let relay = RecordedRelay::of_wide_records(runtime, ["acme", "beta"], FIELDS, 1_000).await;
    let columns = layout(&wide_columns(FIELDS));
    let framing = RuntimeRecordBatch::snapshot_section_framing(&columns)
        .assured("the columns of the table are ones a page carries");
    let carried = CarriedRelay::over(relay, Executor::default(), columns).await;
    let mut request = first_rows();
    let both = carried.page(&request, None).await;
    let [rows] = &both.batches[..] else {
        panic!("a page gathers its rows into one batch");
    };
    let two_rows = batch_payload_bytes(rows);
    for (spare, expected) in [
        (0, 1),
        (framing / 5, 1),
        (framing / 5 * 3, 1),
        (framing - 1, 1),
        (framing, 2),
    ] {
        let taken = two_rows
            .checked_add(spare)
            .assured("the lengths of a test's rows are far below 64 bits");
        request.max_bytes = u32::try_from(taken).assured("the test's rows fit a request");
        let page = carried.page(&request, None).await;
        let arrived = carried.carry(&request, Ok(page)).await;
        let arrived = match arrived {
            Ok(arrived) => arrived,
            Err(refusal) => panic!("{spare} bytes beside the rows of the page: {refusal:?}"),
        };
        assert_eq!(row_tenants(&arrived).len(), expected, "{spare} spare bytes");
    }
    carried.close().await;
}

/// A body that finds nothing left of what its page set aside is drawn through the page's
/// allowance. A share without room for it runs the reply again within a larger one, and waits for
/// that one while it holds nothing.
#[nervix_primitives::test]
async fn bodies_beyond_what_a_page_set_aside_wait_for_a_larger_share() {
    let executor = narrow_sections();
    let numbers = (0..48).collect::<Vec<_>>();
    // 48 rows of 4 KiB travel in four bodies.
    let rows = numbered(&numbers, 4 * 1024);
    // Room for the first body, but not for a second one beside it.
    let room = NARROW_SECTION
        .checked_add(NARROW_SECTION / 2)
        .assured("a section and a half fit u64");
    let held = hold_all_but(&executor, MemoryClass::Bulk, room);
    let rows = &rows;
    let mut replying = pin!(
        executor.within_allowance(MemoryClass::Bulk, 1, |share| async move {
            let mut charges = BodyCharges {
                remaining: None,
                framing: share.limits().snapshot_header_bytes.as_u64(),
            };
            section_bodies(&share, vec![rows.clone()], &mut charges).await
        })
    );
    until_it_waits_for_memory(&executor, replying.as_mut()).await;
    drop(held);
    let bodies = timeout(PATIENCE, replying)
        .await
        .assured("the reply goes on once the node has room")
        .assured("the class holds four bodies")
        .assured("the rows are encoded")
        .assured("no row outgrows a section");
    assert_eq!(bodies.len(), 4);
    for body in &bodies {
        let length = u64::try_from(body.len()).assured("a body in memory fits u64");
        assert!(length <= NARROW_SECTION, "{length} bytes in one section");
    }
}

/// Every row a page takes for another node sets aside what its reply needs. Rows that come without
/// it are a fault of the owner, which it reports instead of sending them.
#[nervix_primitives::test]
async fn rows_without_memory_for_their_reply_are_not_sent() {
    let relay = RecordedRelay::of_texts(Runtime::default(), ["acme"], 100).await;
    let executor = relay.node.runtime.inspection_executor();
    let read = relay.node.read(&relay.table, &layout(&text_columns()));
    let page = relay.node.page(executor, &read).await;
    let error = stream_state_table_page(executor, Ok(page), u64::MAX)
        .await
        .err()
        .assured("a page for this node itself sets nothing aside for a reply");
    let cause = error.downcast_ref::<StatePageExchangeError>();
    assert!(
        matches!(cause, Some(StatePageExchangeError::Framing)),
        "{error:?}"
    );
}

/// The columns of the rows a test sends without an owner.
fn numbered_columns() -> [SchemaField; 2] {
    [
        column("number", ParseAsType::U64),
        column("note", ParseAsType::String),
    ]
}

/// One row for each of `numbers`, with a text of `bytes` bytes.
fn numbered(numbers: &[u64], bytes: usize) -> RecordBatch {
    let notes = numbers.iter().map(|_| "n".repeat(bytes));
    RecordBatch::try_new(
        layout(&numbered_columns()),
        vec![
            StdArc::new(UInt64Array::from_iter_values(numbers.iter().copied())),
            StdArc::new(StringArray::from_iter_values(notes)),
        ],
    )
    .assured("the columns are the declared ones")
}

/// Where the branch of the tenant `name` stands. A reader only compares positions, so any bytes in
/// the order of the names do.
fn at(name: &str) -> BranchKeyPosition {
    BranchKeyPosition::new(name.as_bytes().to_vec())
}

/// The position after the row `sequence` of the tenant `name`.
fn through(name: &str, sequence: u64) -> StateTableBranchPosition {
    StateTableBranchPosition {
        branch: Some(at(name)),
        rows: StateTableBranchRows::Through(StateTableRowPosition::Sequence(sequence)),
    }
}

/// `rows` rows of the tenant `name`.
fn run(name: &str, rows: u64) -> StateTableRunTransfer {
    StateTableRunTransfer {
        branch: BranchKey::to_remote_key(&Some(tenant(name))),
        rows,
    }
}

/// One encoded body, with the identity a descriptor names it by.
#[derive(Clone)]
struct SentBody {
    identity: StatePageBody,
    bytes: Vec<u8>,
}

impl SentBody {
    async fn of(executor: &Executor, rows: RecordBatch) -> Self {
        let body = RuntimeRecordBatch::from_record_batch(rows.schema(), rows)
            .assured("the rows have columns a state table can have")
            .encode_arrow_snapshot_section(executor)
            .await
            .assured("a few rows fit one section");
        let job = executor.charge_nothing(MemoryClass::Bulk);
        let IdentifiedBody { identity, body, .. } = identified_body(body, job)
            .await
            .assured("a body in memory has a digest");
        Self {
            identity,
            bytes: body.to_vec(),
        }
    }
}

/// The bytes of one page stream.
#[derive(Clone)]
struct SentBytes {
    bytes: Vec<u8>,
    read: usize,
}

impl SentBytes {
    fn of(bytes: Vec<u8>) -> Self {
        Self { bytes, read: 0 }
    }
}

impl PageStream for SentBytes {
    fn content_length(&self) -> u64 {
        u64::try_from(self.bytes.len()).assured("bytes in memory are counted by u64")
    }

    async fn read_into(
        &mut self,
        buffer: &mut BudgetedBuffer,
        length: usize,
    ) -> Result<(), Report<StatePageExchangeError>> {
        let end = self
            .read
            .checked_add(length)
            .assured("a reader asks for no more than the stream declares");
        let Some(next) = self.bytes.get(self.read..end) else {
            return Err(Report::new(StatePageExchangeError::Receive));
        };
        buffer
            .try_extend_from_slice(next)
            .change_context(StatePageExchangeError::Admission)?;
        self.read = end;
        Ok(())
    }

    async fn ends(&mut self) -> Result<bool, Report<StatePageExchangeError>> {
        Ok(self.read == self.bytes.len())
    }
}

/// A page of a window's rows that a test sends itself: three rows, two of the tenant `acme` and one
/// of `beta`, until the test changes what the descriptor says or what follows it.
#[derive(Clone)]
struct SentPage {
    descriptor: StateTablePageDescriptor,
    bodies: Vec<Vec<u8>>,
}

impl SentPage {
    /// The page, each of its rows with a text of `bytes` bytes.
    async fn of(executor: &Executor, bytes: usize) -> Self {
        let body = SentBody::of(executor, numbered(&[4, 9, 1], bytes)).await;
        Self {
            descriptor: StateTablePageDescriptor {
                runs: vec![run("acme", 2), run("beta", 1)],
                positions: StateTableRowPositions::Sequences(vec![4, 9, 1]),
                reached: Some(StateTableReach::Branch(through("beta", 1))),
                bodies: vec![body.identity],
            },
            bodies: vec![body.bytes],
        }
    }

    /// Lets the page carry `bodies` instead of its own.
    fn carry(&mut self, bodies: impl IntoIterator<Item = SentBody>) {
        self.descriptor.bodies.clear();
        self.bodies.clear();
        for SentBody { identity, bytes } in bodies {
            self.descriptor.bodies.push(identity);
            self.bodies.push(bytes);
        }
    }

    /// The identity of the page's one body.
    fn identity(&mut self) -> &mut StatePageBody {
        self.descriptor
            .bodies
            .first_mut()
            .assured("a page is made with one body")
    }

    /// The page as its stream carries it.
    async fn stream(&self, executor: &Executor) -> SentBytes {
        framed(executor, Ok(self.descriptor.clone()), &self.bodies).await
    }
}

/// A page stream as an owner frames it: the length of the descriptor in eight little-endian bytes,
/// the descriptor, then the bodies in order.
async fn framed(executor: &Executor, reply: StateTablePageReply, bodies: &[Vec<u8>]) -> SentBytes {
    let limit = PoolClass::Bulk.payload_limit(executor);
    let (descriptor, _charge) = reply
        .encode_rkyv(executor.clone(), PoolClass::Bulk, limit)
        .await
        .assured("the descriptor of a few rows is short");
    let length = u64::try_from(descriptor.len()).assured("bytes in memory are counted by u64");
    let mut bytes = length.to_le_bytes().to_vec();
    bytes.extend_from_slice(&descriptor);
    for body in bodies {
        bytes.extend_from_slice(body);
    }
    SentBytes::of(bytes)
}

/// What a node whose memory is `reader` makes of `stream` as the answer to `request`, when it waits
/// for memory as long as `waits_for`.
async fn received_by(
    reader: &Executor,
    stream: SentBytes,
    request: &ReadStateTablePage,
    waits_for: Duration,
) -> Received {
    receive_state_table_page(
        reader,
        stream,
        request,
        &layout(&numbered_columns()),
        waits_for,
    )
    .await
}

/// The rows of `page`, which arrived in one body.
fn arrived_rows(page: &StateTablePage) -> &RecordBatch {
    let [rows] = page.batches.as_slice() else {
        panic!(
            "a page of one body arrives in one batch, not {}",
            page.batches.len()
        );
    };
    rows
}

/// A reader learns where each row stands in its branch, whatever kind of row it is.
#[nervix_primitives::test]
async fn every_kind_of_row_arrives_with_its_position() {
    let executor = Executor::default();
    let page = SentPage::of(&executor, 1).await;
    let seen = |digest| SeenKeyPosition {
        seen_at: Timestamp::from_unix_nanos(7),
        key: SeenKeyDigest::new([digest; SeenKeyDigest::BYTES]),
    };
    let held = |arrival| HeldRowPosition { route: 1, arrival };
    for (table, positions) in [
        (
            section_of(ModelKind::WindowProcessor, ProcessorStateSection::Rows),
            StateTableRowPositions::Sequences(vec![4, 9, 1]),
        ),
        (
            section_of(
                ModelKind::WindowProcessor,
                ProcessorStateSection::Accumulators,
            ),
            StateTableRowPositions::Accumulators(vec![0, 1, 0]),
        ),
        (
            section_of(ModelKind::Correlator, ProcessorStateSection::Left),
            StateTableRowPositions::HeldRecords(vec![3, 8, 2]),
        ),
        (
            section_of(ModelKind::Reorderer, ProcessorStateSection::Pending),
            StateTableRowPositions::HeldRows(vec![held(5), held(6), held(1)]),
        ),
        (
            section_of(ModelKind::Deduplicator, ProcessorStateSection::Keys),
            StateTableRowPositions::SeenKeys(vec![seen(0), seen(1), seen(0)]),
        ),
    ] {
        let mut page = page.clone();
        page.descriptor.positions = positions.clone();
        let stream = page.stream(&executor).await;
        let request = ReadStateTablePage {
            table,
            ..first_rows()
        };
        let arrived = received_by(&executor, stream, &request, PATIENCE)
            .await
            .assured("the page agrees with itself and with the read")
            .assured("the page is no refusal");
        assert_eq!(row_tenants(&arrived), ["acme", "acme", "beta"]);
        assert_eq!(arrived.positions, positions);
        assert_eq!(arrived.reached, page.descriptor.reached);
        assert_eq!(arrived_rows(&arrived), &numbered(&[4, 9, 1], 1));
    }
}

/// One way in which a page breaks its contract with the reader.
struct Breach {
    name: &'static str,
    page: SentPage,
    request: ReadStateTablePage,
}

impl Breach {
    fn of(name: &'static str, page: &SentPage, change: impl FnOnce(&mut Self)) -> Self {
        let mut breach = Self {
            name,
            page: page.clone(),
            request: first_retained_rows(),
        };
        change(&mut breach);
        breach
    }

    /// Why a reader cannot use the page. It holds nothing of it afterwards.
    async fn refusal(&self) -> Report<StatePageExchangeError> {
        let reader = Executor::default();
        let stream = self.page.stream(&reader).await;
        let name = self.name;
        let error = match received_by(&reader, stream, &self.request, PATIENCE).await {
            Err(error) => error,
            Ok(Ok(_)) => panic!("{name}: presented as a page"),
            Ok(Err(reason)) => panic!("{name}: read as the refusal {reason:?} of the owner"),
        };
        let held = reader.memory(MemoryClass::Bulk).reserved_bytes;
        assert_eq!(held, 0, "{name}: a refused page gives its memory back");
        error
    }

    async fn assert_framing(self) {
        let error = self.refusal().await;
        assert!(
            matches!(error.current_context(), StatePageExchangeError::Framing),
            "{}: {error:?}",
            self.name
        );
    }
}

/// A reader uses no page whose descriptor contradicts itself or names more, or other, rows than the
/// read asked for. A page that comes no further than the read already is would never end it.
#[nervix_primitives::test]
async fn a_descriptor_that_disagrees_with_itself_or_the_read_is_refused() {
    let page = &SentPage::of(&Executor::default(), 1).await;
    let breaches = [
        Breach::of("more rows than the read takes", page, |breach| {
            breach.request.max_rows = NonZeroU64::new(2).assured("two is not zero");
        }),
        Breach::of("a branch without rows", page, |breach| {
            breach.page.descriptor.runs.push(run("zeta", 0));
        }),
        Breach::of("two rows of a branch that keeps one", page, |breach| {
            breach.request.table = first_rows().table;
            breach.page.descriptor.positions = StateTableRowPositions::OnePerBranch;
        }),
        Breach::of("rows of another kind of state", page, |breach| {
            breach.page.descriptor.positions = StateTableRowPositions::HeldRecords(vec![4, 9, 1]);
        }),
        Breach::of("a branch whose rows turn back", page, |breach| {
            breach.page.descriptor.positions = StateTableRowPositions::Sequences(vec![9, 4, 1]);
        }),
        Breach::of("a branch with one row twice", page, |breach| {
            breach.page.descriptor.positions = StateTableRowPositions::Sequences(vec![4, 4, 1]);
        }),
        Breach::of("a row without a position", page, |breach| {
            breach.page.descriptor.positions = StateTableRowPositions::Sequences(vec![4, 9]);
        }),
        Breach::of("a position without a row", page, |breach| {
            breach.page.descriptor.positions = StateTableRowPositions::Sequences(vec![4, 9, 1, 2]);
        }),
        Breach::of("more rows than u64 counts", page, |breach| {
            breach.request.max_rows = NonZeroU64::MAX;
            breach.page.descriptor.runs = vec![run("acme", u64::MAX), run("beta", 1)];
        }),
        Breach::of("rows of a page that examined nothing", page, |breach| {
            breach.page.descriptor.reached = None;
        }),
        Breach::of("the position the read is at", page, |breach| {
            breach.request.after = Some(through("beta", 1));
        }),
        Breach::of("a position before the read's", page, |breach| {
            breach.request.after = Some(through("zeta", 0));
        }),
        Breach::of(
            "a position past the last branch asked for",
            page,
            |breach| {
                breach.request.until = Some(at("acme"));
            },
        ),
        Breach::of("a key without a field", page, |breach| {
            for run in &mut breach.page.descriptor.runs {
                run.branch = RemoteBranchKey::Direct(Box::default());
            }
        }),
    ];
    for breach in breaches {
        breach.assert_framing().await;
    }
}

/// A reader uses no rows but those of the bodies the descriptor names, whole and unchanged, and
/// takes no more bytes than it asked for.
#[nervix_primitives::test]
async fn bodies_that_disagree_with_their_descriptor_or_the_read_are_refused() {
    let executor = &Executor::default();
    let page = &SentPage::of(executor, 1).await;
    let three = SentBody::of(executor, numbered(&[4, 9, 1], 1)).await;
    let others = SentBody::of(executor, numbered(&[5, 6, 7], 1)).await;
    let two = SentBody::of(executor, numbered(&[4, 9], 1)).await;
    let four = SentBody::of(executor, numbered(&[4, 9, 1, 2], 1)).await;
    let none = SentBody::of(executor, numbered(&[], 1)).await;
    assert_eq!(
        three.bytes.len(),
        others.bytes.len(),
        "only the digest tells them apart"
    );
    let breaches = [
        Breach::of("fewer rows than the branches have", page, |breach| {
            breach.page.carry([two.clone()]);
        }),
        Breach::of("more rows than the branches have", page, |breach| {
            breach.page.carry([four]);
        }),
        Breach::of("a body without rows", page, |breach| {
            breach.page.carry([three.clone(), none.clone()]);
        }),
        Breach::of("rows without a body", page, |breach| breach.page.carry([])),
        Breach::of("a body for no rows", page, |breach| {
            breach.page.carry([none]);
            breach.page.descriptor.runs.clear();
            breach.page.descriptor.positions = StateTableRowPositions::Sequences(Vec::new());
        }),
        Breach::of("more bodies than rows", page, |breach| {
            breach.page.carry([two.clone(), two.clone()]);
            breach.page.descriptor.runs = vec![run("acme", 1)];
            breach.page.descriptor.positions = StateTableRowPositions::Sequences(vec![4]);
        }),
        Breach::of("the digest of other rows", page, |breach| {
            *breach.page.identity() = others.identity.clone();
        }),
        Breach::of("a body longer than what follows", page, |breach| {
            let identity = breach.page.identity();
            identity.bytes = identity.bytes.checked_add(1).assured("a body is short");
        }),
        Breach::of("a body shorter than what follows", page, |breach| {
            let identity = breach.page.identity();
            identity.bytes = identity.bytes.checked_sub(1).assured("a body has bytes");
        }),
        Breach::of("a body longer than u64 counts", page, |breach| {
            breach.page.carry([three.clone(), others.clone()]);
            breach.page.identity().bytes = u64::MAX;
        }),
        Breach::of("bytes after the last body", page, |breach| {
            breach.page.bodies.push(others.bytes.clone());
        }),
        Breach::of("more bytes than the read takes", page, |breach| {
            let bytes = breach.page.identity().bytes;
            let fewer = bytes.checked_sub(1).assured("a body has bytes");
            breach.request.max_bytes = u32::try_from(fewer).assured("a body is short");
        }),
    ];
    for breach in breaches {
        breach.assert_framing().await;
    }
}

/// The rows of a page have exactly the columns this node's own schedule gives the table.
#[nervix_primitives::test]
async fn a_body_with_other_columns_than_the_table_is_refused() {
    let executor = &Executor::default();
    let page = &SentPage::of(executor, 1).await;
    let rows = numbered(&[4, 9, 1], 1);
    let [number, note] = numbered_columns();
    let fewer = rows.project(&[0]).assured("the rows have a first column");
    let more = RecordBatch::try_new(
        layout(&[
            number.clone(),
            note.clone(),
            column("more", ParseAsType::U64),
        ]),
        vec![
            rows.column(0).clone(),
            rows.column(1).clone(),
            rows.column(0).clone(),
        ],
    )
    .assured("the columns are the declared ones");
    let swapped = RecordBatch::try_new(
        layout(&[
            column("number", ParseAsType::String),
            column("note", ParseAsType::U64),
        ]),
        vec![rows.column(1).clone(), rows.column(0).clone()],
    )
    .assured("the columns are the declared ones");
    let renamed = RecordBatch::try_new(
        layout(&[column("other", ParseAsType::U64), note]),
        rows.columns().to_vec(),
    )
    .assured("the columns are the declared ones");
    for (name, rows) in [
        ("a missing column", fewer),
        ("a column too many", more),
        ("columns of other types", swapped),
        ("a column of another name", renamed),
    ] {
        let body = SentBody::of(executor, rows).await;
        let breach = Breach::of(name, page, |breach| breach.page.carry([body]));
        let error = breach.refusal().await;
        assert!(
            matches!(error.current_context(), StatePageExchangeError::Columns),
            "{name}: {error:?}"
        );
    }
}

/// Nothing follows an owner's refusal, and a stream that is not framed as a page is no page.
#[nervix_primitives::test]
async fn a_stream_that_is_no_page_is_refused() {
    let executor = &Executor::default();
    let mut request = first_retained_rows();
    request.max_bytes = 1024;
    let mut cut_short = SentPage::of(executor, 1).await.stream(executor).await.bytes;
    cut_short.truncate(16);
    let refused = Err(StateInspectionRejection::NotReady.into());
    let refusal_with_a_body = framed(executor, refused, &[vec![1]]).await.bytes;
    // The read was planned by that very state, so it cannot be the one that outdates the plan.
    let outdated_by_its_own_state = Err(StateTablePageRefusal::Superseded {
        revision: request.control_revision,
    });
    let superseded_by_its_own_state = framed(executor, outdated_by_its_own_state, &[]).await.bytes;

    let bound = PoolClass::Bulk.payload_limit(executor);
    let past_bound = bound
        .checked_add(1)
        .assured("the bound of a message is far below u64");
    let bound = usize::try_from(bound).assured("the bound of a message fits memory");
    let mut long_descriptor = past_bound.to_le_bytes().to_vec();
    let framed_length = bound
        .checked_add(9)
        .assured("the bound of a message fits memory");
    long_descriptor.resize(framed_length, 0);
    let too_many = framed_length
        .checked_add(1024)
        .assured("the bound of a message fits memory");

    for (name, bytes) in [
        ("fewer bytes than a length", vec![0; 7]),
        ("a descriptor cut short", cut_short),
        ("a descriptor longer than a message", long_descriptor),
        (
            "more bytes than a descriptor and the bodies asked for",
            vec![0; too_many],
        ),
        ("a refusal with a body", refusal_with_a_body),
        (
            "a plan outdated by the state it was made by",
            superseded_by_its_own_state,
        ),
    ] {
        let error = received_by(executor, SentBytes::of(bytes), &request, PATIENCE)
            .await
            .err()
            .assured("the stream holds no page");
        assert!(
            matches!(error.current_context(), StatePageExchangeError::Framing),
            "{name}: {error:?}"
        );
    }

    let mut noise = 16_u64.to_le_bytes().to_vec();
    noise.extend_from_slice(&[0xff; 16]);
    let error = received_by(executor, SentBytes::of(noise), &request, PATIENCE)
        .await
        .err()
        .assured("the stream holds no page");
    assert!(
        matches!(error.current_context(), StatePageExchangeError::Descriptor),
        "{error:?}"
    );
}

/// Runs `work` until it waits for room in the bulk memory of `executor`. The first in line takes
/// whatever is free while it waits.
async fn until_it_waits_for_memory(executor: &Executor, mut work: Pin<&mut impl Future>) {
    for _ in 0..1024 {
        nervix_primitives::task::consume_budget().await;
        let polled = futures_util::poll!(work.as_mut());
        assert!(
            polled.is_pending(),
            "the work ended without the memory it needs"
        );
        if executor.memory(MemoryClass::Bulk).available_bytes() == 0 {
            return;
        }
        nervix_primitives::task::yield_now().await;
    }
    panic!("the work never came to wait for memory");
}

/// The bytes of a text that make a page larger than what a task encodes or decodes itself.
const LONG_TEXT: usize = 256 * 1024;

/// Room for the descriptor of a few rows, but not for a page of long texts.
const DESCRIPTOR_ROOM: u64 = 64 * 1024;

/// A page is the answer to a read its owner has already served, so a busy control permit holds the
/// page back and refuses nothing.
#[nervix_primitives::test]
async fn an_owner_waits_for_the_control_permit_to_send_a_page() {
    let owner = single_worker_executor();
    let reader = Executor::default();
    let carried = CarriedRelay::of_texts(owner.clone(), reader, ["acme", "beta"], LONG_TEXT).await;
    let page = carried.page(&first_rows(), None).await;
    let full = FilledCpuPlace::fill(&owner, CpuSemaphore::Control).await;
    let mut sending = pin!(stream_state_table_page(&owner, Ok(page), u64::MAX));
    until_it_waits_for_the_permit(&owner, sending.as_mut()).await;
    full.release().await;
    let sent = timeout(PATIENCE, sending)
        .await
        .assured("the page is sent once the permit is free");
    assert!(sent.is_ok(), "the owner refuses no page it has read");
    carried.close().await;
}

/// The rows of a received page were already read, so a busy control permit holds them back and
/// refuses nothing.
#[nervix_primitives::test]
async fn a_reader_waits_for_the_control_permit_to_decode_a_page() {
    let page = SentPage::of(&Executor::default(), LONG_TEXT).await;
    let reader = single_worker_executor();
    let stream = page.stream(&reader).await;
    let request = first_retained_rows();
    let full = FilledCpuPlace::fill(&reader, CpuSemaphore::Control).await;
    // The answer is there, so the reader waits for the permit even when it waits for no memory.
    let mut receiving = pin!(received_by(&reader, stream, &request, Duration::ZERO));
    until_it_waits_for_the_permit(&reader, receiving.as_mut()).await;
    full.release().await;
    let arrived = timeout(PATIENCE, receiving)
        .await
        .assured("the page is decoded once the permit is free")
        .assured("the page agrees with the read")
        .assured("the page is no refusal");
    assert_eq!(arrived_rows(&arrived), &numbered(&[4, 9, 1], LONG_TEXT));
}

/// A read answers a statement. It never waits behind the data work whose state it reads.
#[nervix_primitives::test]
async fn a_page_is_read_sent_and_received_while_every_data_path_permit_is_held() {
    let owner = single_worker_executor();
    let reader = single_worker_executor();
    let tenants = ["acme", "beta"];
    let carried = CarriedRelay::of_texts(owner.clone(), reader.clone(), tenants, LONG_TEXT).await;
    let busy_owner = FilledCpuPlace::fill(&owner, CpuSemaphore::DataPath).await;
    let busy_reader = FilledCpuPlace::fill(&reader, CpuSemaphore::DataPath).await;
    let request = first_rows();
    let page = timeout(PATIENCE, carried.page(&request, None))
        .await
        .assured("a page is read beside held data-path permits");
    let arrived = carried
        .carry(&request, Ok(page))
        .await
        .assured("the page is no refusal");
    assert_eq!(row_tenants(&arrived), tenants);
    busy_owner.release().await;
    busy_reader.release().await;
    carried.close().await;
}

/// A reader without room for a page waits for it. It holds nothing meanwhile, so whatever frees the
/// memory can always go on.
#[nervix_primitives::test]
async fn a_reader_without_room_waits_and_then_presents_the_page() {
    let page = SentPage::of(&Executor::default(), LONG_TEXT).await;
    let reader = Executor::default();
    let stream = page.stream(&reader).await;
    let request = first_retained_rows();
    let held = hold_all_but(&reader, MemoryClass::Bulk, DESCRIPTOR_ROOM);
    let mut receiving = pin!(received_by(&reader, stream, &request, PATIENCE));
    until_it_waits_for_memory(&reader, receiving.as_mut()).await;
    drop(held);
    let arrived = timeout(PATIENCE, receiving)
        .await
        .assured("the page is received once the reader has room")
        .assured("the page agrees with the read")
        .assured("the page is no refusal");
    assert_eq!(arrived_rows(&arrived), &numbered(&[4, 9, 1], LONG_TEXT));
    assert!(
        arrived.memory.is_some(),
        "the rows stay charged until they are presented"
    );
}

/// A reader waits for memory as long as its read allows and no longer, for the descriptor and again
/// for the bodies. The time begins with the wait: the owner may have looked for rows until the
/// reader's own time was over, and what it found would be lost for memory that others hold only for
/// a moment.
#[nervix_primitives::test(start_paused = true)]
async fn a_reader_waits_for_memory_as_long_as_its_read_allows() {
    const ALLOWED: Duration = Duration::from_secs(10);
    let page = SentPage::of(&Executor::default(), LONG_TEXT).await;
    let reader = Executor::default();
    let stream = page.stream(&reader).await;
    let request = first_retained_rows();
    for room in [0, DESCRIPTOR_ROOM] {
        let held = hold_all_but(&reader, MemoryClass::Bulk, room);
        let asked_at = Instant::now();
        let refused = received_by(&reader, stream.clone(), &request, ALLOWED)
            .await
            .assured("the page agrees with the read");
        assert_eq!(
            refused.err(),
            Some(StateInspectionRejection::Deadline.into())
        );
        assert_eq!(asked_at.elapsed(), ALLOWED);
        let free = reader.memory(MemoryClass::Bulk).available_bytes();
        assert_eq!(
            free, room,
            "a read that goes without its page holds nothing"
        );
        drop(held);
    }
    let arrived = received_by(&reader, stream, &request, Duration::ZERO)
        .await
        .assured("the page agrees with the read")
        .assured("a page that finds its room at once needs no time to wait");
    assert_eq!(row_tenants(&arrived), ["acme", "acme", "beta"]);
}

/// A page that takes more than all the memory a reader could ever have is refused at once, also
/// while other reads hold some of it.
#[nervix_primitives::test]
async fn a_page_the_reader_could_never_hold_is_refused_at_once() {
    let page = SentPage::of(&Executor::default(), LONG_TEXT).await;
    let reader = small_bulk_executor();
    let stream = page.stream(&reader).await;
    let _held = hold_all_but(&reader, MemoryClass::Bulk, DESCRIPTOR_ROOM);
    let request = first_retained_rows();
    let refused = timeout(PATIENCE, received_by(&reader, stream, &request, PATIENCE))
        .await
        .assured("the reader does not wait for room it never has")
        .assured("the page agrees with the read");
    assert_eq!(
        refused.err(),
        Some(StateInspectionRejection::ReplyTooLarge.into())
    );
}
