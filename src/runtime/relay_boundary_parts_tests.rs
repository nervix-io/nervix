//! Relay boundary tests for a batch whose rows need more acknowledgement records than their node
//! has relay memory for.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that such a batch leaves its node in parts, for its relay's owner and
//!   for consumers on other nodes: the records of two parts at a time, the next part once the last
//!   of either was answered, and no gate, channel turn or relay memory held or asked for in
//!   between. That the node counts all it holds for such a batch, and nothing for one that goes
//!   whole. That a row can wait for one in the part after it, that a batch waits for as long as its
//!   rows are answered, and that it ends when none of them is for a whole delivery's bound. That a
//!   route change, the end of the batch's producer, a drop of the relay, state left behind and a
//!   part that fails each reach only the rows no node admitted yet, and that a branch's forwarder
//!   hands no later batch on before the last part. That a swap sees each part that got through.
//!   That whoever handed the batch on, a correlator and an error route included, answers each row
//!   by what became of the row's own part, and that until then the source of every row hears that
//!   it is still in hand. And that a batch whose records just fit goes whole.
//! - **Depends on.** The runtime relay boundary, authenticated loopback transports between nodes
//!   and the runtime test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::VecDeque, ops::Range, time::Duration};

use arrow_array::{cast::AsArray as _, types::Int64Type};
use futures_util::FutureExt as _;
use nervix_execution::{DataLimits, ExecutionConfig, Executor, OperationLimits};
use nervix_interconnect::{RelayMessagePosition, RelayMessageSpan, TransportOptions};
use nervix_models::{
    AckMode, ClusterNodeName, HeldMemoryHolder, IngestorName, ParseAsType, RemoteAckRegistration,
    StopCutKind, StopCuts,
};
use nervix_primitives::{
    sync::Arc,
    task::{JoinHandle, spawn, unconstrained},
    time::{sleep, timeout},
};
use nonzero_ext::nonzero;
use ubyte::ByteUnit;

use super::{
    reroute_tests::{
        FailoverInstallation, node_forwarding_to_a_live_owner, relay_producer, spawn_forward,
        wait_quiescent,
    },
    *,
};
use crate::{
    runtime::{
        correlator::{CorrelatorOutputContext, enqueue_correlator_output},
        held_batches::HeldBatchLine,
        message_error_delivery::{MessageErrorDelivery, MessageErrorRouteTarget, tests::test_plan},
        processors::{RelayProcessorOutputNode, RelayProcessorOutputsNode},
        relay_batch::CutRelayBatch,
        relay_part::RelayEnd,
        relay_transit::RelayStanding,
        test_fixtures::{
            commit_relay_batch_bound, commit_remote_ack_alive_interval,
            delivering_nodes::{HANG_GUARD, ReceivingRun, TakenBatch},
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckProgress, AckSet},
    runtime_schema::RuntimeValue,
};

/// The alive interval the tests of reported rows commit.
const ALIVE_INTERVAL: Duration = Duration::from_millis(100);

/// How long a delivery that waits is watched to show that it waits.
pub(super) const WAITING: Duration = Duration::from_millis(200);

/// How many parts of one batch are out at once: with their receiver, which has not answered every
/// row of them.
const PARTS_OUT: usize = 2;

/// Rows whose records alone take more than the whole relay memory of [`small_node`].
pub(super) const ROWS: usize = 1_200;

/// Half of [`ROWS`], whose numbers fit [`SHORT_BODY`].
const HALF: usize = ROWS / 2;

/// Rows that take nearly the whole relay memory of [`small_node`], with their records, their
/// numbers and the longest question it writes.
const JUST_HELD: usize = 900;

/// A body for which the numbers of [`ROWS`] rows are too long.
const SHORT_BODY: ByteUnit = ByteUnit::Kibibyte(8);

/// A body no row fits, so a node that takes no longer one refuses whatever is sent to it.
pub(super) const NO_ROW: ByteUnit = ByteUnit::Byte(1);

/// A node whose relay memory has no room for the records of [`ROWS`] rows, and which sends such a
/// batch to one destination in several parts. One question describes the rows of a part.
pub(super) fn small_node() -> Executor {
    let defaults = ExecutionConfig::default();
    Executor::new(ExecutionConfig {
        data: DataLimits {
            data: ByteUnit::Kibibyte(109),
            transfer_extra: ByteUnit::Kibibyte(1),
            ..defaults.data
        },
        limits: OperationLimits {
            relay_encoded_bytes: ByteUnit::Kibibyte(16),
            relay_decoded_bytes: ByteUnit::Kibibyte(15),
            relay_scratch_bytes: ByteUnit::Kibibyte(13),
            ..defaults.limits
        },
        ..defaults
    })
    .expect("Data holds two of the smaller relay operations")
}

/// The dispatcher with which `runtime` reaches the other node.
pub(super) fn dispatcher_of(runtime: &Runtime) -> StdArc<RemoteDispatcher> {
    runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("the fixture's runtime belongs to a cluster")
}

/// How many rows at a time the node of `runtime` sends to `destinations` relays on the other node
/// of a batch it can never hold whole.
fn rows_in_a_part(runtime: &Runtime, destinations: usize) -> usize {
    let receivers = vec![named::<ClusterNodeName>("node-2"); destinations];
    dispatcher_of(runtime).rows_in_a_part(&receivers)
}

/// The parts in which the node of `runtime`, a [`small_node`], sends [`ROWS`] rows to one
/// destination: each of the length a part has, and at last what is left after them.
fn parts_of_all_rows(runtime: &Runtime) -> Vec<Range<usize>> {
    let part = rows_in_a_part(runtime, 1);
    let parts: Vec<_> = (0..ROWS)
        .step_by(part)
        .map(|begins| begins..ROWS.min(begins + part))
        .collect();
    assert!(
        parts.len() > PARTS_OUT + 1,
        "the fixture's rows go in more parts than are out at once"
    );
    parts
}

/// Has `receiver` take no longer body than `body` from the node of `runtime` from now on, as the
/// committed record of its node says.
pub(super) fn commit_body_bound(runtime: &Runtime, receiver: &ReceivingRun, body: ByteUnit) {
    commit_relay_batch_bound(
        &dispatcher_of(runtime).interconnect,
        &receiver.transport,
        body.as_u64(),
    );
}

/// How long a delivery from the node of `runtime` may take.
pub(super) fn delivery_bound(runtime: &Runtime) -> Duration {
    dispatcher_of(runtime)
        .registry
        .timing()
        .remote_relay_total_timeout
}

/// Lets `time` pass. Nothing is on its way between the two nodes meanwhile, so the clock runs on at
/// once.
pub(super) async fn let_time_pass(time: Duration) {
    nervix_primitives::time::pause();
    sleep(time).await;
    nervix_primitives::time::resume();
}

/// The number of each row at `positions` of a numbered batch.
pub(super) fn numbers(positions: Range<usize>) -> Vec<i64> {
    positions
        .map(|position| i64::try_from(position).expect("a fixture's rows fit i64"))
        .collect()
}

/// The number each row of `batch` carries, in the batch's order.
pub(super) fn carried(batch: &RuntimeRecordBatch) -> Vec<i64> {
    let values = batch.batch().column(0).as_primitive::<Int64Type>();
    values.values().to_vec()
}

/// What `completion` has reported about its row by now: the row's outcome, or `None` while a share
/// of the row is still owed its answer.
fn answer(completion: &mut AckCompletion) -> Option<AckOutcome> {
    loop {
        match unconstrained(completion.wait_for_progress()).now_or_never()? {
            AckProgress::Alive => {}
            AckProgress::Complete(outcome) => return Some(outcome),
        }
    }
}

/// A batch of relay `orders` whose rows each carry their own number and wait for their own
/// acknowledgement. The batch holds one share of each row, as the batch a producer hands on does.
pub(super) struct NumberedRows {
    pub(super) batch: RelayRecordBatch,
    completions: Vec<AckCompletion>,
}

impl NumberedRows {
    /// Rows that carry the numbers `positions` and nothing else.
    pub(super) fn new(positions: Range<usize>) -> Self {
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        Self::carrying(positions, schema, |number| {
            vec![("value".to_string(), RuntimeValue::I64(number))]
        })
    }

    /// Rows that carry the numbers `positions` beside a note, which is empty in every row but the
    /// one with the number `noted`, where it is too long for [`SHORT_BODY`].
    fn with_a_long_note(positions: Range<usize>, noted: i64) -> Self {
        let too_long = SHORT_BODY.as_u64().arch_into();
        Self::with_notes(
            positions,
            |number| if number == noted { too_long } else { 0 },
        )
    }

    /// Rows that carry the numbers `positions` beside a note of as many letters as `letters` gives
    /// for the row's number.
    pub(super) fn with_notes(positions: Range<usize>, letters: impl Fn(i64) -> usize) -> Self {
        let schema = test_schema(&[("value", ParseAsType::I64), ("note", ParseAsType::String)]);
        Self::carrying(positions, schema, |number| {
            vec![
                ("value".to_string(), RuntimeValue::I64(number)),
                (
                    "note".to_string(),
                    RuntimeValue::String("x".repeat(letters(number))),
                ),
            ]
        })
    }

    /// Rows of `schema` that carry what `fields` gives for each of the numbers `positions`.
    fn carrying(
        positions: Range<usize>,
        schema: Arc<CompiledSchema>,
        fields: impl Fn(i64) -> Vec<(String, RuntimeValue)>,
    ) -> Self {
        let mut acks = Vec::with_capacity(positions.len());
        let mut completions = Vec::with_capacity(positions.len());
        for _ in positions.clone() {
            let (row, completion) = AckSet::root();
            acks.push(row);
            completions.push(completion);
        }
        let numbers = numbers(positions);
        let rows = schema
            .batch_from_test_rows(numbers.iter().map(|number| fields(*number)))
            .expect("the fixture's rows match their schema");
        let ingested = RecordMetadataColumns::from_nanos(numbers.clone(), numbers);
        let batch = RelayRecordBatch::from_runtime_batch(schema, None, rows, ingested, acks)
            .expect("the fixture gives each row its own sidecars");
        Self { batch, completions }
    }

    /// The shares of the rows each of `parts`, parts of this batch, took.
    fn of_each(&self, parts: &VecDeque<TakenPart>) -> impl Iterator<Item = &[AckSet]> {
        parts.iter().map(|part| &self.batch.acks[part.rows()])
    }

    /// Asserts that every row at `rows` still owes its answer to the batch's own share alone, and
    /// succeeds once that share is answered, as the batch's producer answers it. So everything that
    /// took a share of the row has answered it, and nothing answered one twice.
    pub(super) async fn assert_each_answered_once(&mut self, rows: Range<usize>) {
        for row in rows {
            nervix_primitives::task::consume_budget().await;
            assert_eq!(
                answer(&mut self.completions[row]),
                None,
                "row {row} has its outcome before its producer answered for it"
            );
            self.batch.acks[row].ack_success();
            assert_eq!(
                self.outcome(row).await,
                AckOutcome::Ack,
                "row {row} succeeds with its producer's answer"
            );
        }
    }

    /// Asserts that every row at `rows` failed, for its source to send again.
    pub(super) async fn assert_each_refused(&mut self, rows: Range<usize>) {
        for row in rows {
            nervix_primitives::task::consume_budget().await;
            assert!(
                matches!(self.outcome(row).await, AckOutcome::NoAck(_)),
                "row {row} was not refused"
            );
        }
    }

    /// Asserts that every row at `rows` still owes its answer, and that its source hears time and
    /// again from now on that the row is in hand.
    async fn assert_reported_alive(&mut self, rows: impl IntoIterator<Item = usize>) {
        for row in rows {
            nervix_primitives::task::consume_budget().await;
            let completion = &mut self.completions[row];
            assert_eq!(answer(completion), None, "row {row} has its outcome");
            for _ in 0..3 {
                nervix_primitives::task::consume_budget().await;
                let progress = timeout(HANG_GUARD, completion.wait_for_progress())
                    .await
                    .unwrap_or_else(|_| panic!("nothing reports row {row} alive"));
                assert_eq!(progress, AckProgress::Alive, "row {row} got its outcome");
            }
        }
    }

    /// Waits for the outcome of `row`.
    pub(super) async fn outcome(&mut self, row: usize) -> AckOutcome {
        let completion = &mut self.completions[row];
        timeout(HANG_GUARD, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                if let AckProgress::Complete(outcome) = completion.wait_for_progress().await {
                    return outcome;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("a share of row {row} was never answered"))
    }
}

/// One part of a batch as the node it went to holds it, before that node decides on it.
pub(super) struct ArrivedPart {
    pub(super) held: TakenBatch,
    /// The number each row of the part carries, in the part's order.
    pub(super) numbers: Vec<i64>,
}

impl ArrivedPart {
    /// Waits until `delivery` sends `receiver` the next part. A delivery that gives its rows up
    /// instead fails the test with the reason.
    pub(super) async fn next(
        receiver: &mut ReceivingRun,
        delivery: &mut JoinHandle<RelayDispatchResult>,
    ) -> Self {
        let received = timeout(HANG_GUARD, async {
            nervix_primitives::select! {
                biased;
                received = receiver.received.recv() => received,
                ended = &mut *delivery => {
                    let refused = ended
                        .expect("the delivery's task joins")
                        .expect_err("a delivery with rows left to send is not done");
                    panic!("the delivery gave its rows up: {:#}", refused.cause)
                }
            }
        })
        .await
        .expect("a delivery with nothing to wait for sends its next part")
        .expect("the transport keeps its application queue");
        Self::of(TakenBatch::from_received(received)).await
    }

    /// Waits until a task of the other node, such as the relay's forwarder there, sends `receiver`
    /// the next part.
    pub(super) async fn sent_to(receiver: &mut ReceivingRun) -> Self {
        let received = timeout(HANG_GUARD, receiver.received.recv())
            .await
            .expect("a node with nothing to wait for sends the next part")
            .expect("the transport keeps its application queue");
        Self::of(TakenBatch::from_received(received)).await
    }

    /// The part `held` is.
    pub(super) async fn of(held: TakenBatch) -> Self {
        // Another node's memory decodes the body, for the receiver's holds it meanwhile.
        let body = held.payload.batch_ipc.clone();
        let rows = RuntimeRecordBatch::decode_arrow_ipc(&Executor::default(), body)
            .await
            .expect("the part's body decodes");
        Self {
            numbers: carried(&rows),
            held,
        }
    }

    /// Takes the part in, as its receiver does once it has room for it, and tells `sender` so.
    pub(super) fn admit(&self, sender: &Runtime) {
        self.held.admit_to(sender);
    }

    /// Tells `sender` that every row of the part succeeded.
    pub(super) fn acknowledge_all(&self, sender: &Runtime) {
        acknowledge_rows(sender, &self.held.payload.acks);
    }
}

/// Tells `sender` that each of `rows`, which asked for an answer of its own, succeeded.
fn acknowledge_rows(sender: &Runtime, rows: &[Option<RemoteAckRegistration>]) {
    for registration in rows {
        let registration = registration
            .as_ref()
            .expect("every row asks for its own acknowledgement");
        sender.handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Ack));
    }
}

/// A part its receiver took in and decoded. The receiver keeps no memory for the part any more, and
/// still owes the node that sent it an answer for each row.
struct TakenPart {
    /// The number each row carries, in the part's order.
    numbers: Vec<i64>,
    acks: Vec<Option<RemoteAckRegistration>>,
}

impl TakenPart {
    /// Takes `arrived` in, and tells `sender` so.
    fn of(arrived: ArrivedPart, sender: &Runtime) -> Self {
        arrived.admit(sender);
        let ArrivedPart { held, numbers } = arrived;
        Self {
            numbers,
            acks: held.payload.acks,
        }
    }

    /// Where the part's rows, which carry their positions, lie in their batch.
    fn rows(&self) -> Range<usize> {
        let first = self.numbers.first().expect("a part has rows");
        let begins = usize::try_from(*first).expect("a fixture's rows carry their positions");
        begins..begins + self.numbers.len()
    }

    /// Tells `sender` that every row at `rows` of the part succeeded.
    fn acknowledge(&self, sender: &Runtime, rows: Range<usize>) {
        acknowledge_rows(sender, &self.acks[rows]);
    }

    fn acknowledge_all(&self, sender: &Runtime) {
        acknowledge_rows(sender, &self.acks);
    }

    fn acknowledge_all_but_the_last(&self, sender: &Runtime) {
        self.acknowledge(sender, 0..self.acks.len() - 1);
    }

    fn acknowledge_the_last(&self, sender: &Runtime) {
        self.acknowledge(sender, self.acks.len() - 1..self.acks.len());
    }
}

/// The parts of a batch its receiver took in before the next one waits, none of whose rows it has
/// answered.
struct TakenParts {
    parts: VecDeque<TakenPart>,
    /// How many of the batch's rows they took. No later row was sent.
    sent: usize,
}

impl TakenParts {
    /// Takes in, for `receiver`, what `delivery` sends from `sender` until the next part waits.
    async fn before_the_wait(
        sender: &Runtime,
        receiver: &mut ReceivingRun,
        delivery: &mut JoinHandle<RelayDispatchResult>,
    ) -> Self {
        let first = ArrivedPart::next(receiver, delivery).await;
        Self::with_the_first(first, sender, receiver, delivery).await
    }

    /// The same, once the `first` of the parts arrived.
    async fn with_the_first(
        first: ArrivedPart,
        sender: &Runtime,
        receiver: &mut ReceivingRun,
        delivery: &mut JoinHandle<RelayDispatchResult>,
    ) -> Self {
        let mut parts = VecDeque::from([TakenPart::of(first, sender)]);
        while parts.len() < PARTS_OUT {
            nervix_primitives::task::consume_budget().await;
            let arrived = ArrivedPart::next(receiver, delivery).await;
            parts.push_back(TakenPart::of(arrived, sender));
        }
        assert_waits(receiver, delivery).await;
        Self::of(parts)
    }

    /// Takes in, for `receiver`, what the relay's owner forwarder sends from `sender` until the
    /// next part waits.
    async fn from_the_relays_owner(sender: &Runtime, receiver: &mut ReceivingRun) -> Self {
        let first = ArrivedPart::sent_to(receiver).await;
        Self::from_owner_with_the_first(first, sender, receiver).await
    }

    /// The same, once `first` arrived from the owner's forwarder.
    async fn from_owner_with_the_first(
        first: ArrivedPart,
        sender: &Runtime,
        receiver: &mut ReceivingRun,
    ) -> Self {
        let mut parts = VecDeque::from([TakenPart::of(first, sender)]);
        while parts.len() < PARTS_OUT {
            nervix_primitives::task::consume_budget().await;
            let arrived = ArrivedPart::sent_to(receiver).await;
            parts.push_back(TakenPart::of(arrived, sender));
        }
        assert_nothing_arrives(receiver).await;
        Self::of(parts)
    }

    fn of(parts: VecDeque<TakenPart>) -> Self {
        let last = parts.back().expect("a batch goes in parts");
        let sent = last.rows().end;
        Self { parts, sent }
    }

    /// Tells `sender` that every row of the latest part whose rows wait succeeded.
    fn answer_the_latest(&mut self, sender: &Runtime) {
        let latest = self.parts.pop_back().expect("a part waits for its answers");
        latest.acknowledge_all(sender);
    }

    /// Tells `sender` that every row that still waits succeeded.
    fn answer_the_rest(self, sender: &Runtime) {
        for part in self.parts {
            part.acknowledge_all(sender);
        }
    }
}

/// Asserts that `delivery` waits: it sends `receiver` nothing more, and it has not ended either.
pub(super) async fn assert_waits(
    receiver: &mut ReceivingRun,
    delivery: &mut JoinHandle<RelayDispatchResult>,
) {
    nervix_primitives::select! {
        biased;
        _ = receiver.received.recv() => panic!("the receiver gets nothing while the delivery waits"),
        _ = &mut *delivery => panic!("a delivery with rows left to send is not done"),
        () = sleep(WAITING) => {}
    }
}

/// Asserts that the relay's owner sends `receiver` nothing for now.
pub(super) async fn assert_nothing_arrives(receiver: &mut ReceivingRun) {
    let received = timeout(WAITING, receiver.received.recv()).await;
    assert!(received.is_err(), "the receiver gets nothing for now");
}

/// How `delivery` ended, once it has.
pub(super) async fn end_of(delivery: &mut JoinHandle<RelayDispatchResult>) -> RelayDispatchResult {
    timeout(HANG_GUARD, delivery)
        .await
        .expect("a delivery with nothing to wait for ends")
        .expect("the delivery's task joins")
}

/// The bytes the records of a delivery to the other node take, whose rows have the shares `rows`.
fn bytes_of_records(rows: &[AckSet]) -> u64 {
    RemoteDispatchRegistry::record_storage_bytes(&named("node-2"), rows)
        .expect("a delivery can name the fixture's rows")
        .expect("the fixture's rows carry acknowledgements")
}

/// Asserts that the records of `parts`, each given by the shares of its rows, are soon all the
/// relay memory `runtime` holds, that they count as held for a batch in parts, and that nothing
/// waits for the rest of the memory: a class that a charge waits for reports no room.
async fn assert_holds_only_the_records_of<'a>(
    runtime: &Runtime,
    parts: impl IntoIterator<Item = &'a [AckSet]>,
) {
    let records = parts.into_iter().map(bytes_of_records).sum();
    let expected = HeldRelayMemory {
        all: records,
        for_parts: records,
    };
    assert_relay_memory_comes_to(runtime, expected).await;
}

/// Asserts that `runtime` soon holds no relay memory, and never asked for more than its whole relay
/// memory.
pub(super) async fn assert_relay_memory_is_back(runtime: &Runtime) {
    let nothing = HeldRelayMemory {
        all: 0,
        for_parts: 0,
    };
    assert_relay_memory_comes_to(runtime, nothing).await;
    assert_eq!(runtime.executor().data_memory().refused, 0);
}

/// The relay memory a node holds, and how much of it the node counts as held for batches in parts.
#[derive(Debug, PartialEq)]
struct HeldRelayMemory {
    all: u64,
    for_parts: u64,
}

impl HeldRelayMemory {
    /// What the node of `runtime` holds now.
    fn of(runtime: &Runtime) -> Self {
        Self {
            all: runtime.executor().data_memory().total_bytes,
            for_parts: dispatcher_of(runtime)
                .interconnect
                .relay_parts_memory()
                .held_bytes(),
        }
    }
}

/// Asserts that `runtime` soon holds the relay memory `expected`. Its transport lets go of the
/// bytes it sent in its own time.
async fn assert_relay_memory_comes_to(runtime: &Runtime, expected: HeldRelayMemory) {
    let settled = timeout(HANG_GUARD, async {
        while HeldRelayMemory::of(runtime) != expected {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        settled.is_ok(),
        "the node holds {:?} instead of {expected:?}",
        HeldRelayMemory::of(runtime)
    );
}

/// The boundary of relay `orders` on `runtime` (which owns it on `node-1`), with remote readers
/// `(node_name, reader_name, mode)` and `capacity` places per branch.
pub(super) fn orders_consumed_with_capacity(
    runtime: &Runtime,
    consumers: &[(&str, &str, AckMode)],
    capacity: NonZeroUsize,
) -> Arc<RelayBoundaryServices> {
    install_unpaced_test_domain(runtime, &domain("default"));
    let mut readers = RemoteRuntimeConsumers::default();
    for (node_name, reader, mode) in consumers {
        readers.add(
            Some(&named(node_name)),
            &test_reader(reader),
            *mode,
            ReadUnits::Every,
        );
    }
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::unparametrized_with_capacity(capacity),
        &readers,
        Some(dispatcher_of(runtime)),
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    services.replace_owner_routes(
        &RelayOwnerRoutes::single(named("node-1")),
        RouteChange::Planned,
    );
    services
}

/// The boundary of relay `orders` on `runtime`, which owns it, with one attached reader on each of
/// `nodes` and one place per branch.
pub(super) fn orders_consumed_by(runtime: &Runtime, nodes: &[&str]) -> Arc<RelayBoundaryServices> {
    let consumers: Vec<_> = nodes
        .iter()
        .map(|node| (*node, "orders", AckMode::Attached))
        .collect();
    orders_consumed_with_capacity(runtime, &consumers, NonZeroUsize::MIN)
}

/// Publishes `batch` into relay `orders` on its local owner `runtime`, returning once the branch's
/// part has stored it and started any remote forwarders.
pub(super) async fn publish_on_owner(
    runtime: &Runtime,
    services: &Arc<RelayBoundaryServices>,
    batch: &RelayRecordBatch,
) {
    timeout(
        HANG_GUARD,
        runtime.ingest_stream_boundary_message(
            &domain("default"),
            &named("orders"),
            services,
            batch,
        ),
    )
    .await
    .expect("the owner's part makes room for the batch")
    .expect("the owner's part takes the batch");
}

/// How far the relay of `services` is on this node, as a swap that has yet to hold it sees it.
fn standing(services: &RelayBoundaryServices) -> RelayStanding {
    services.transit_for_unit(Unit::SINGLE).standing()
}

/// Waits until the relay of `services` shows that something got through it since `before`.
async fn until_shown_through(services: &RelayBoundaryServices, before: RelayStanding) {
    let shown = timeout(HANG_GUARD, async {
        while !standing(services).let_a_batch_through_since(before) {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert!(shown.is_ok(), "the relay shows what got through it");
}

/// Asserts that `consumer`, on the relay's own node, gets the rows with the numbers `rest` whole,
/// and answers for each.
pub(super) async fn assert_consumes_the_rest(consumer: &mut RelayRuntimeFanIn, rest: Range<usize>) {
    let delivered = timeout(HANG_GUARD, consumer.recv())
        .await
        .expect("the rest goes on once the part before it is answered")
        .expect("the consumer stays attached");
    assert_eq!(carried(&delivered.batch), numbers(rest));
    for ack in &delivered.acks {
        ack.ack_success();
    }
}

/// The branch of an ingestor whose root relay is `orders`, which `services` are the boundary of on
/// `runtime`.
fn branch_ingesting_orders(
    runtime: &Runtime,
    services: &Arc<RelayBoundaryServices>,
) -> BranchRuntime {
    let ingested = domain("default");
    let relay = named::<RelayName>("orders");
    let ingestor = named::<IngestorName>("order_ingestor");
    let source = runtime
        .inner
        .metrics
        .resolve_node_batch_metrics(NodeBatchMetricsSpec {
            unit: Unit::SINGLE,
            domain: &ingested,
            kind: ModelKind::Ingestor,
            node: &ModelName::from(&ingestor),
            relay: &relay,
            physical_node_id: None,
            direction: "sent",
            branch: None,
        });
    let producer = relay_producer(runtime, services, &CancellationToken::new());
    BranchRuntime {
        key: None,
        work: None,
        runtime: runtime.clone(),
        executor: runtime.executor().clone(),
        domain_clock: test_domain_clock(&ingested),
        domain: ingested,
        routing: None,
        routing_snapshot: None,
        owner: NodeUnitRef::new(NodeRef::new(ModelKind::Ingestor, ingestor), Unit::SINGLE),
        root_relay: relay.clone(),
        relays: ahash::HashMap::from_iter([(relay, producer)]),
        materialized_states: ahash::HashMap::default(),
        relay_state_epoch: None,
        processors: ahash::HashMap::default(),
        metrics: BranchRuntimeMetrics {
            source_dirty: BranchMetricsMark::default(),
            processor_dirty: ahash::HashMap::default(),
            source: Some(source),
            source_input: None,
            processor_inputs: ahash::HashMap::default(),
            processor_outputs: ahash::HashMap::default(),
        },
        remote_ack_timing: runtime.remote_ack_timing().clone(),
        _held: None,
        unit_tenure: None,
    }
}

/// The branch of a correlator, `correlator`, whose pairs go to relay `orders`, which `services` are
/// the boundary of on `runtime`.
fn branch_pairing_orders(
    runtime: &Runtime,
    services: &Arc<RelayBoundaryServices>,
    correlator: &ModelName,
) -> BranchRuntime {
    let mut branch = branch_ingesting_orders(runtime, services);
    let relay = named::<RelayName>("orders");
    let pairs = runtime
        .inner
        .metrics
        .resolve_node_batch_metrics(NodeBatchMetricsSpec {
            unit: Unit::SINGLE,
            domain: &branch.domain,
            kind: ModelKind::Correlator,
            node: correlator,
            relay: &relay,
            physical_node_id: None,
            direction: "sent",
            branch: None,
        });
    let outputs = ahash::HashMap::from_iter([(relay.clone(), pairs)]);
    let metrics = &mut branch.metrics;
    metrics
        .processor_outputs
        .insert(correlator.clone(), outputs);
    metrics
        .processor_dirty
        .insert(correlator.clone(), BranchMetricsMark::default());
    branch.owner = NodeUnitRef::new(
        NodeRef::new(ModelKind::Correlator, correlator.clone()),
        Unit::SINGLE,
    );
    branch.routing_snapshot = Some(StdArc::new(DomainRoutingSnapshot {
        relay_schemas: ahash::HashMap::from_iter([(
            relay,
            test_schema(&[("value", ParseAsType::I64)]),
        )]),
        ..DomainRoutingSnapshot::default()
    }));
    branch
}

/// The records of a batch take more than all the relay memory of its node, so the batch reaches its
/// relay's owner in parts. The node keeps the records of two parts at a time. Until the last record
/// of one of them is answered the rest holds nothing and asks for nothing, and then it goes on the
/// channel's next position. Nothing waits for the records of the last parts. All the while the node
/// counts at least what it holds for the batch: a part on its way with its body and its question,
/// and an admitted one with its records alone.
#[nervix_primitives::test]
async fn a_batch_with_more_records_than_relay_memory_reaches_its_owner_in_parts() {
    let (node, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let mut rows = NumberedRows::new(0..ROWS);
    let mut forward = spawn_forward(runtime, &services, rows.batch.clone());

    let mut positions = Vec::new();
    let mut out = VecDeque::new();
    for part in parts_of_all_rows(runtime) {
        nervix_primitives::task::consume_budget().await;
        if out.len() == PARTS_OUT {
            assert_waits(&mut owner, &mut forward).await;
            assert_holds_only_the_records_of(runtime, rows.of_each(&out)).await;
            let earliest: TakenPart = out.pop_front().expect("two parts are out");
            earliest.acknowledge_the_last(runtime);
        }
        let arrived = ArrivedPart::next(&mut owner, &mut forward).await;
        assert_eq!(arrived.numbers, numbers(part));
        let held = HeldRelayMemory::of(runtime);
        let records: u64 = rows.of_each(&out).map(bytes_of_records).sum();
        assert!(
            records < held.all && held.all <= held.for_parts,
            "with a part on its way beside records of {records} bytes the node holds {held:?}"
        );
        positions.push(arrived.held.payload.delivery);
        let taken = TakenPart::of(arrived, runtime);
        taken.acknowledge_all_but_the_last(runtime);
        out.push_back(taken);
    }
    end_of(&mut forward)
        .await
        .expect("the owner admitted every row, so nothing keeps the delivery");
    assert_holds_only_the_records_of(runtime, rows.of_each(&out)).await;
    for part in out {
        part.acknowledge_the_last(runtime);
    }

    for (sequence, position) in (0..).zip(&positions) {
        assert_eq!(
            position.channel_incarnation,
            positions[0].channel_incarnation
        );
        assert_eq!(position.sequence, sequence);
    }
    rows.assert_each_answered_once(0..ROWS).await;
    assert_relay_memory_is_back(runtime).await;
    owner.stop_with_nothing_more().await;
}

/// The relay's owner hands such a batch on to a consumer on another node in parts too, each part
/// where its rows lie among the relay's messages. Its forwarder takes no other batch before the
/// last part, so the batch that follows overtakes none of them, and then that batch waits for no
/// record.
#[nervix_primitives::test]
async fn a_consumer_gets_every_part_of_such_a_batch_before_the_batch_that_follows() {
    let (node, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let services = orders_consumed_with_capacity(
        runtime,
        &[("node-2", "orders", AckMode::Attached)],
        nonzero!(2usize),
    );
    let mut rows = NumberedRows::new(0..ROWS);
    publish_on_owner(runtime, &services, &rows.batch).await;
    let mut following = NumberedRows::new(ROWS..ROWS + 1);
    publish_on_owner(runtime, &services, &following.batch).await;

    let mut first_message = None;
    let mut out = VecDeque::new();
    for part in parts_of_all_rows(runtime) {
        nervix_primitives::task::consume_budget().await;
        if out.len() == PARTS_OUT {
            assert_nothing_arrives(&mut consumer).await;
            assert_holds_only_the_records_of(runtime, rows.of_each(&out)).await;
            let earliest: TakenPart = out.pop_front().expect("two parts are out");
            earliest.acknowledge_the_last(runtime);
        }
        let arrived = ArrivedPart::sent_to(&mut consumer).await;
        assert_eq!(arrived.numbers, numbers(part.clone()));
        let RelayPayloadRoute::Routed(routed) = &arrived.held.payload.route else {
            panic!("a relay's consumer gets the relay's routed messages");
        };
        let first = *first_message.get_or_insert(routed.first);
        assert_eq!(first.offset(part.start.arch_into()), Some(routed.first));
        if part.end == ROWS {
            assert_nothing_arrives(&mut consumer).await;
        }
        let taken = TakenPart::of(arrived, runtime);
        taken.acknowledge_all_but_the_last(runtime);
        out.push_back(taken);
    }

    let arrived = ArrivedPart::sent_to(&mut consumer).await;
    assert_eq!(arrived.numbers, numbers(ROWS..ROWS + 1));
    arrived.admit(runtime);
    arrived.acknowledge_all(runtime);
    assert_holds_only_the_records_of(runtime, rows.of_each(&out)).await;
    for part in out {
        part.acknowledge_the_last(runtime);
    }

    rows.assert_each_answered_once(0..ROWS).await;
    following.assert_each_answered_once(0..1).await;
    assert_relay_memory_is_back(runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// A row can wait for one right after it before it is answered, as the first record of a pair waits
/// for the second, and the batch can be cut between the two. So the owner answers the last row of
/// each part only once it has the part after it. Every part goes all the same.
#[nervix_primitives::test]
async fn a_row_that_waits_for_the_part_after_it_keeps_that_part_from_no_owner() {
    let (node, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let mut rows = NumberedRows::new(0..ROWS);
    let mut forward = spawn_forward(runtime, &services, rows.batch.clone());

    let mut before: Option<TakenPart> = None;
    for part in parts_of_all_rows(runtime) {
        nervix_primitives::task::consume_budget().await;
        let arrived = ArrivedPart::next(&mut owner, &mut forward).await;
        assert_eq!(arrived.numbers, numbers(part));
        let taken = TakenPart::of(arrived, runtime);
        taken.acknowledge_all_but_the_last(runtime);
        if let Some(before) = before.replace(taken) {
            before.acknowledge_the_last(runtime);
        }
    }
    end_of(&mut forward)
        .await
        .expect("the owner admitted every row");
    let last = before.expect("the batch has a last part");
    last.acknowledge_the_last(runtime);

    rows.assert_each_answered_once(0..ROWS).await;
    assert_relay_memory_is_back(runtime).await;
    owner.stop_with_nothing_more().await;
}

/// The consumer of a relay needs long for one row of the first part. The relay's owner hands every
/// later part on all the same, each once the consumer answered the one before it.
#[nervix_primitives::test]
async fn one_row_without_an_answer_keeps_no_later_part_from_its_consumer() {
    let (node, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let services = orders_consumed_by(runtime, &["node-2"]);
    let mut rows = NumberedRows::new(0..ROWS);
    publish_on_owner(runtime, &services, &rows.batch).await;

    let mut parts = parts_of_all_rows(runtime).into_iter();
    let first = ArrivedPart::sent_to(&mut consumer).await;
    assert_eq!(first.numbers, numbers(parts.next().expect("a first part")));
    let first = TakenPart::of(first, runtime);
    first.acknowledge_all_but_the_last(runtime);
    for part in parts {
        nervix_primitives::task::consume_budget().await;
        let arrived = ArrivedPart::sent_to(&mut consumer).await;
        assert_eq!(arrived.numbers, numbers(part));
        TakenPart::of(arrived, runtime).acknowledge_all(runtime);
    }
    first.acknowledge_the_last(runtime);

    rows.assert_each_answered_once(0..ROWS).await;
    assert_relay_memory_is_back(runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// The rest of a batch waits for as long as its owner goes on answering rows, however slowly: a
/// slow node costs time only. Once the owner answers no row at all for a whole delivery's bound, the
/// rows it was not sent fail for their source to send again, so the batch never waits for good. The
/// owner still answers for the rows it took.
#[nervix_primitives::test]
async fn a_batch_in_parts_waits_while_rows_are_answered_and_no_longer_than_its_bound_after() {
    let (node, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let bound = delivery_bound(runtime);
    let mut rows = NumberedRows::new(0..ROWS);
    let mut forward = spawn_forward(runtime, &services, rows.batch.clone());
    let mut taken = TakenParts::before_the_wait(runtime, &mut owner, &mut forward).await;
    let sent = taken.sent;

    let slow = taken.parts.front().expect("two parts are out");
    for row in 0..3 {
        nervix_primitives::task::consume_budget().await;
        let_time_pass(bound * 3 / 4).await;
        slow.acknowledge(runtime, row..row + 1);
    }
    assert_waits(&mut owner, &mut forward).await;

    let_time_pass(bound * 2).await;
    let refused = end_of(&mut forward)
        .await
        .expect_err("a batch waits for no answer longer than its bound");
    assert_eq!(carried(&refused.rows.batch), numbers(sent..ROWS));
    assert!(matches!(
        refused.cause.current_context(),
        RelayRefusal::RemoteAcknowledgements
    ));
    rows.assert_each_refused(sent..ROWS).await;
    let slow = taken.parts.pop_front().expect("two parts are out");
    slow.acknowledge(runtime, 3..slow.acks.len());
    taken.answer_the_rest(runtime);
    rows.assert_each_answered_once(0..sent).await;
    assert_relay_memory_is_back(runtime).await;
    owner.stop_with_nothing_more().await;
}

/// A consumer took in parts of a batch and then answers no row for as long as a delivery may take.
/// The relay's owner fails the rows after those parts for their source to send again, and goes on
/// with its next batch, which would otherwise wait behind them for good. The consumer still answers
/// for the rows it took.
#[nervix_primitives::test]
async fn an_owner_whose_consumer_answers_no_row_within_the_bound_goes_on_with_its_next_batch() {
    let (node, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let services = orders_consumed_with_capacity(
        runtime,
        &[("node-2", "orders", AckMode::Attached)],
        nonzero!(2usize),
    );
    let mut rows = NumberedRows::new(0..ROWS);
    publish_on_owner(runtime, &services, &rows.batch).await;
    let mut following = NumberedRows::new(ROWS..ROWS + 1);
    publish_on_owner(runtime, &services, &following.batch).await;
    let taken = TakenParts::from_the_relays_owner(runtime, &mut consumer).await;
    let sent = taken.sent;

    let_time_pass(delivery_bound(runtime)).await;
    let arrived = ArrivedPart::sent_to(&mut consumer).await;
    assert_eq!(arrived.numbers, numbers(ROWS..ROWS + 1));
    arrived.admit(runtime);
    arrived.acknowledge_all(runtime);

    rows.assert_each_refused(sent..ROWS).await;
    taken.answer_the_rest(runtime);
    rows.assert_each_answered_once(0..sent).await;
    following.assert_each_answered_once(0..1).await;
    assert_relay_memory_is_back(runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// The records of a batch take most of its node's relay memory, but all of the batch just fits. So
/// the relay's owner hands it on whole, none of its rows waits for an answer to those before it, and
/// the node counts nothing as held for a batch in parts.
#[nervix_primitives::test]
async fn a_batch_that_just_fits_relay_memory_reaches_its_consumer_without_waiting_for_an_answer() {
    let (node, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let services = orders_consumed_by(runtime, &["node-2"]);
    let mut rows = NumberedRows::new(0..JUST_HELD);
    publish_on_owner(runtime, &services, &rows.batch).await;

    let mut unanswered = Vec::new();
    while unanswered.len() < JUST_HELD {
        nervix_primitives::task::consume_budget().await;
        let arrived = ArrivedPart::sent_to(&mut consumer).await;
        let admitted = unanswered.len();
        assert_eq!(
            arrived.numbers,
            numbers(admitted..admitted + arrived.numbers.len())
        );
        arrived.admit(runtime);
        unanswered.extend(arrived.held.payload.acks);
    }
    let held = HeldRelayMemory {
        all: bytes_of_records(&rows.batch.acks),
        for_parts: 0,
    };
    assert_relay_memory_comes_to(runtime, held).await;

    acknowledge_rows(runtime, &unanswered);
    rows.assert_each_answered_once(0..JUST_HELD).await;
    assert_relay_memory_is_back(runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// Consumers on two other nodes each have a forwarder of their own: both receive every part of a
/// large batch once and in order, and the batch's rows succeed once both consumers answered for
/// them.
#[nervix_primitives::test]
async fn consumers_on_two_nodes_each_receive_every_part_through_their_own_forwarder() {
    let (node, _, first_consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let second_consumer = node
        .run_of(&named("node-3"), TransportOptions::default())
        .await;
    let runtime = &node.runtime;
    let services = orders_consumed_by(runtime, &["node-2", "node-3"]);
    let mut rows = NumberedRows::new(0..ROWS);
    publish_on_owner(runtime, &services, &rows.batch).await;

    let drain = |mut receiver: ReceivingRun, runtime: Runtime| {
        spawn(async move {
            let mut seen = Vec::new();
            while seen.len() < ROWS {
                nervix_primitives::task::consume_budget().await;
                let arrived = ArrivedPart::sent_to(&mut receiver).await;
                arrived.admit(&runtime);
                arrived.acknowledge_all(&runtime);
                seen.extend(arrived.numbers);
            }
            (seen, receiver)
        })
    };
    let first = drain(first_consumer, runtime.clone());
    let second = drain(second_consumer, runtime.clone());
    let (first_seen, first_consumer) = timeout(HANG_GUARD, first)
        .await
        .expect("node-2 receives every part")
        .expect("node-2 task joins");
    let (second_seen, second_consumer) = timeout(HANG_GUARD, second)
        .await
        .expect("node-3 receives every part")
        .expect("node-3 task joins");
    assert_eq!(first_seen, numbers(0..ROWS));
    assert_eq!(second_seen, numbers(0..ROWS));

    rows.assert_each_answered_once(0..ROWS).await;
    assert_relay_memory_is_back(runtime).await;
    first_consumer.stop_with_nothing_more().await;
    second_consumer.stop_with_nothing_more().await;
}

/// The owner's node takes no further part of the batch once it admitted the first. The delivery
/// gives back the rows after that part alone, and the rows of the part keep what became of them.
#[nervix_primitives::test]
async fn a_delivery_that_fails_between_parts_gives_back_only_the_rows_after_them() {
    let (node, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let part = rows_in_a_part(runtime, 1);
    let mut rows = NumberedRows::new(0..ROWS);
    let mut forward = spawn_forward(runtime, &services, rows.batch.clone());

    let first = ArrivedPart::next(&mut owner, &mut forward).await;
    commit_body_bound(runtime, &owner, NO_ROW);
    first.admit(runtime);
    first.acknowledge_all(runtime);
    let refused = end_of(&mut forward)
        .await
        .expect_err("the owner's node takes no further row");

    assert_eq!(carried(&refused.rows.batch), numbers(part..ROWS));
    rows.assert_each_refused(part..ROWS).await;
    rows.assert_each_answered_once(0..part).await;
    assert_relay_memory_is_back(runtime).await;
    owner.stop_with_nothing_more().await;
}

/// One row of the second part is longer than the consumer's node takes. The part ends there and its
/// rows from that one on fail for their source to send again. The rows after the part are the
/// owner's to hand on like its next batch, so they still reach the consumer.
#[nervix_primitives::test]
async fn a_part_that_fails_keeps_no_later_row_from_its_consumer() {
    let (node, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    commit_body_bound(runtime, &consumer, SHORT_BODY);
    let services = orders_consumed_by(runtime, &["node-2"]);
    let second = parts_of_all_rows(runtime).swap_remove(1);
    let later = second.end..ROWS;
    let noted = second.start + 50;
    let long = i64::try_from(noted).expect("a fixture's rows fit i64");
    let mut rows = NumberedRows::with_a_long_note(0..ROWS, long);
    publish_on_owner(runtime, &services, &rows.batch).await;

    let mut expected = numbers(0..noted);
    expected.extend(numbers(later.clone()));
    let mut taken = Vec::new();
    while taken.len() < expected.len() {
        nervix_primitives::task::consume_budget().await;
        let arrived = ArrivedPart::sent_to(&mut consumer).await;
        arrived.admit(runtime);
        arrived.acknowledge_all(runtime);
        taken.extend(arrived.numbers);
    }

    assert_eq!(taken, expected);
    rows.assert_each_refused(noted..second.end).await;
    rows.assert_each_answered_once(0..noted).await;
    rows.assert_each_answered_once(later).await;
    assert_relay_memory_is_back(runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// A producer ends while the records of the parts before the next one are still out. The rows it
/// has not sent fail for their source to send again, and the owner goes on answering for the parts
/// it admitted.
#[nervix_primitives::test]
async fn a_producer_that_ends_between_parts_fails_only_the_rows_it_has_not_sent() {
    let (node, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let mut rows = NumberedRows::new(0..ROWS);
    let lifetime = CancellationToken::new();
    let mut producer = relay_producer(runtime, &services, &lifetime);
    let batch = rows.batch.clone();
    let mut forward = spawn(async move { producer.dispatch_boundary(&batch, None).await });
    let taken = TakenParts::before_the_wait(runtime, &mut owner, &mut forward).await;
    let sent = taken.sent;

    lifetime.cancel();
    let unsent = end_of(&mut forward)
        .await
        .expect_err("a producer that ended sends no further part");

    assert_eq!(carried(&unsent.rows.batch), numbers(sent..ROWS));
    assert!(matches!(
        unsent.cause.current_context(),
        RelayRefusal::ProducerLifetimeEnded
    ));
    rows.assert_each_refused(sent..ROWS).await;
    taken.answer_the_rest(runtime);
    rows.assert_each_answered_once(0..sent).await;
    assert_relay_memory_is_back(runtime).await;
    owner.stop_with_nothing_more().await;
}

/// A change moves the relay's unit while a batch waits between two parts. The change finds no
/// delivery to wait for, since the batch holds no gate there. The rest goes to the unit's new owner,
/// once, as soon as the former owner answered for one of the parts it admitted.
#[nervix_primitives::test]
async fn a_batch_between_two_parts_holds_no_gate_and_follows_its_unit_to_the_new_owner() {
    let (node, services, mut former) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let mut rows = NumberedRows::new(0..ROWS);
    let mut forward = spawn_forward(runtime, &services, rows.batch.clone());
    let mut taken = TakenParts::before_the_wait(runtime, &mut former, &mut forward).await;

    let mut installation = FailoverInstallation::begin(&services);
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);
    new_owner
        .assert_receives_nothing_more("the rest waits for the answers to a part before it")
        .await;

    taken.answer_the_latest(runtime);
    assert_consumes_the_rest(&mut new_owner.consumer, taken.sent..ROWS).await;
    end_of(&mut forward)
        .await
        .expect("the unit's new owner took the rest");
    taken.answer_the_rest(runtime);
    rows.assert_each_answered_once(0..ROWS).await;
    new_owner
        .assert_receives_nothing_more("the rest reaches the new owner's consumer once")
        .await;
    assert_relay_memory_is_back(runtime).await;
    former.stop_with_nothing_more().await;
}

/// A swap moves the relay's consumer to the owner's own node while a batch waits between two parts.
/// The swap finds no gate permit held and withdraws the remote forwarder immediately; the remaining
/// rows are handed directly to the newly registered local consumer, once, so no row misses the
/// consumer and none reaches it twice.
#[nervix_primitives::test]
async fn the_owner_lets_a_swap_pass_between_two_parts_and_hands_the_rest_on_where_it_says() {
    let (node, _, mut former) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let services = orders_consumed_by(runtime, &["node-2"]);
    let mut rows = NumberedRows::new(0..ROWS);
    publish_on_owner(runtime, &services, &rows.batch).await;
    let taken = TakenParts::from_the_relays_owner(runtime, &mut former).await;
    let sent = taken.sent;

    let mut swap = services.fanout.engage_hold(
        None,
        RelayHold::EntriesAndArrivals,
        Instant::now() + Duration::from_secs(30),
        "a swap moves the consumer to the owner's node",
    );
    wait_quiescent(
        &mut swap,
        "a forwarder waiting between two parts holds no gate permit",
    )
    .await;
    let mut consumer = services
        .fanout
        .register_reader(&test_reader("orders"), AckMode::Attached);
    timeout(
        HANG_GUARD,
        services.replace_remote_runtime_consumers(
            &domain("default"),
            &named("orders"),
            &RemoteRuntimeConsumers::default(),
            RouteChange::Planned,
        ),
    )
    .await
    .expect("withdrawing the remote route wakes the waiting forwarder at once");
    drop(swap);

    assert_consumes_the_rest(&mut consumer, sent..ROWS).await;
    taken.answer_the_rest(runtime);
    rows.assert_each_answered_once(0..ROWS).await;
    assert!(
        !matches!(consumer.try_recv(), RelayTryRecv::Batch(_)),
        "the rest reaches the consumer once"
    );
    assert_relay_memory_is_back(runtime).await;
    former.stop_with_nothing_more().await;
}

/// Another node goes on from an earlier copy of the state the relay's rows end in here while a
/// batch waits between two parts. The rows of the parts before keep the answers of their consumer.
/// The owner still hands the rows after them on to every reader, and refuses them beside the
/// readers' answers, so their source sends them again, to the node that has the state now.
#[nervix_primitives::test]
async fn an_owner_refuses_the_parts_it_hands_on_once_their_state_was_left_behind() {
    let (node, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let services = orders_consumed_by(runtime, &["node-2"]);
    let mut rows = NumberedRows::new(0..ROWS);
    publish_on_owner(runtime, &services, &rows.batch).await;
    let taken = TakenParts::from_the_relays_owner(runtime, &mut consumer).await;
    let sent = taken.sent;

    UnitTenure::leave_state_behind(
        services
            .unit(Unit::SINGLE)
            .expect("the unparametrized relay has its single unit")
            .tenure(),
    );
    taken.answer_the_rest(runtime);
    for part in parts_of_all_rows(runtime).into_iter().skip(PARTS_OUT) {
        nervix_primitives::task::consume_budget().await;
        let arrived = ArrivedPart::sent_to(&mut consumer).await;
        assert_eq!(arrived.numbers, numbers(part));
        arrived.admit(runtime);
        arrived.acknowledge_all(runtime);
    }

    rows.assert_each_answered_once(0..sent).await;
    let refused = AckOutcome::NoAck(RelayRefusal::StateLeftBehind.to_string());
    for row in sent..ROWS {
        nervix_primitives::task::consume_budget().await;
        assert_eq!(rows.outcome(row).await, refused, "row {row}");
    }
    assert_relay_memory_is_back(runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// A swap gives up over a relay it has yet to hold when batches wait there and none gets through.
/// A batch on its way to its relay's owner on another node shows with each part the owner took that
/// it goes on, and that it waits until the last one is through.
#[nervix_primitives::test]
async fn a_batch_in_parts_shows_each_part_its_owner_elsewhere_took() {
    let (node, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let mut rows = NumberedRows::new(0..ROWS);
    let mut forward = spawn_forward(runtime, &services, rows.batch.clone());
    let mut taken = VecDeque::new();
    for part in parts_of_all_rows(runtime) {
        nervix_primitives::task::consume_budget().await;
        let before = standing(&services);
        if taken.len() == PARTS_OUT {
            let earliest: Option<TakenPart> = taken.pop_front();
            earliest
                .expect("two parts are out")
                .acknowledge_all(runtime);
        }
        let arrived = ArrivedPart::next(&mut owner, &mut forward).await;
        assert_eq!(arrived.numbers, numbers(part.clone()));
        let undecided = standing(&services);
        assert!(undecided.has_batches_waiting());
        assert!(
            !undecided.let_a_batch_through_since(before),
            "a part its owner has not taken is not through"
        );
        taken.push_back(TakenPart::of(arrived, runtime));
        until_shown_through(&services, before).await;
        assert_eq!(
            standing(&services).has_batches_waiting(),
            part.end < ROWS,
            "the batch waits until its last part is through"
        );
    }
    end_of(&mut forward)
        .await
        .expect("the owner took every part");

    for part in taken {
        part.acknowledge_all(runtime);
    }
    rows.assert_each_answered_once(0..ROWS).await;
    assert_relay_memory_is_back(runtime).await;
    owner.stop_with_nothing_more().await;
}

/// A drop removes the relay while a batch waits between two parts. Every consumer of the relay went
/// with it, so the rows no part took yet count as done, as everything else the owner still held
/// does, and none of them is sent.
#[nervix_primitives::test]
async fn a_drop_between_two_parts_leaves_the_rest_done() {
    let (node, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let services = orders_consumed_by(runtime, &["node-2"]);
    let mut rows = NumberedRows::new(0..ROWS);
    publish_on_owner(runtime, &services, &rows.batch).await;
    let taken = TakenParts::from_the_relays_owner(runtime, &mut consumer).await;

    services.fanout.end_execution(RelayEnd::Dropped);
    taken.answer_the_rest(runtime);
    rows.assert_each_answered_once(0..ROWS).await;
    assert_relay_memory_is_back(runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// A batch's producer answers its rows once the whole batch is in the relay, and the owner reports
/// a row only until it answers it. The source of a row the owner answered early would then hear
/// nothing more, and would send the row again. So the node that delivers the batch reports every
/// row of it alive until the owner admitted the last part, while the batch waits between two parts
/// and while a part is on its way.
#[nervix_primitives::test]
async fn a_batch_in_parts_reports_every_row_alive_until_its_last_part_is_admitted() {
    let (node, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    commit_remote_ack_alive_interval(runtime, ALIVE_INTERVAL);
    let mut rows = NumberedRows::new(0..ROWS);
    let mut forward = spawn_forward(runtime, &services, rows.batch.clone());
    let mut taken = TakenParts::before_the_wait(runtime, &mut owner, &mut forward).await;
    let sent = taken.sent;

    // The owner answered the first row and works on the others. The rows after the parts it took
    // wait on their own node.
    let first = taken
        .parts
        .pop_front()
        .expect("the owner took a first part");
    first.acknowledge(runtime, 0..1);
    rows.assert_reported_alive([0, first.rows().end - 1, sent])
        .await;

    // The owner answered every row it took and has not decided on the next part.
    first.acknowledge(runtime, 1..first.acks.len());
    taken.answer_the_rest(runtime);
    let next = ArrivedPart::next(&mut owner, &mut forward).await;
    rows.assert_reported_alive([0, sent, ROWS - 1]).await;

    commit_body_bound(runtime, &owner, NO_ROW);
    next.admit(runtime);
    next.acknowledge_all(runtime);
    end_of(&mut forward)
        .await
        .expect_err("the owner's node takes no further row");
    let admitted = sent + next.numbers.len();
    rows.assert_each_refused(admitted..ROWS).await;
    rows.assert_each_answered_once(0..admitted).await;
    owner.stop_with_nothing_more().await;
}

/// The relay's owner answered the parts of a batch it took, and a change moved the relay's unit to
/// this node, whose part has no room for the rest yet. `forward` hands the batch to the relay as
/// its producer does. The producer keeps its share of every row until the rest has room, so this
/// node reports every row alive for as long, those the former owner answered included.
async fn assert_reports_the_rows_a_former_owner_answered(
    forward: fn(
        &Runtime,
        &Arc<RelayBoundaryServices>,
        RelayRecordBatch,
    ) -> JoinHandle<RelayDispatchResult>,
) {
    let (node, services, mut former) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    commit_remote_ack_alive_interval(runtime, ALIVE_INTERVAL);
    let mut rows = NumberedRows::new(0..ROWS);
    let mut forward = forward(runtime, &services, rows.batch.clone());
    let taken = TakenParts::before_the_wait(runtime, &mut former, &mut forward).await;
    let sent = taken.sent;

    let mut installation = FailoverInstallation::begin(&services);
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);
    // One batch fills the single place in the local relay part until the consumer takes it.
    publish_on_owner(runtime, &services, &NumberedRows::new(0..1).batch).await;
    taken.answer_the_rest(runtime);
    assert_waits(&mut former, &mut forward).await;
    rows.assert_reported_alive([0, sent - 1, sent, ROWS - 1])
        .await;

    assert_consumes_the_rest(&mut new_owner.consumer, 0..1).await;
    assert_consumes_the_rest(&mut new_owner.consumer, sent..ROWS).await;
    end_of(&mut forward)
        .await
        .expect("the unit's new owner took the rest");
    rows.assert_each_answered_once(0..ROWS).await;
    former.stop_with_nothing_more().await;
}

/// A batch from the ingest path follows its unit to this node between two parts. See
/// [`assert_reports_the_rows_a_former_owner_answered`].
#[nervix_primitives::test]
async fn a_batch_that_follows_its_unit_reports_the_rows_the_former_owner_answered() {
    assert_reports_the_rows_a_former_owner_answered(spawn_forward).await;
}

/// A batch of a producer that holds the relay, as a processor does, follows its unit to this node
/// between two parts. See [`assert_reports_the_rows_a_former_owner_answered`].
#[nervix_primitives::test]
async fn a_producer_whose_unit_moves_reports_the_rows_the_former_owner_answered() {
    assert_reports_the_rows_a_former_owner_answered(|runtime, services, batch| {
        let mut producer = relay_producer(runtime, services, &CancellationToken::new());
        spawn(async move { producer.dispatch_boundary(&batch, None).await })
    })
    .await;
}

/// An earlier batch of the branch is still on its way to the relay's consumer on another node, so
/// the first part of the next one waits for the consumer's channel. The forwarder holds every row
/// of that batch meanwhile, those after the part included, and reports each alive. It goes on
/// reporting the rows after a part while the part is on its way and while they wait for answers.
#[nervix_primitives::test]
async fn the_owner_reports_every_row_it_holds_alive_while_the_first_part_waits() {
    let (node, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let services = orders_consumed_with_capacity(
        runtime,
        &[("node-2", "orders", AckMode::Attached)],
        nonzero!(2usize),
    );
    let after = rows_in_a_part(runtime, 1);
    commit_remote_ack_alive_interval(runtime, ALIVE_INTERVAL);
    let mut earlier = NumberedRows::new(ROWS..ROWS + 1);
    publish_on_owner(runtime, &services, &earlier.batch).await;
    let earlier_arrived = ArrivedPart::sent_to(&mut consumer).await;
    assert_eq!(earlier_arrived.numbers, numbers(ROWS..ROWS + 1));

    let mut rows = NumberedRows::new(0..ROWS);
    publish_on_owner(runtime, &services, &rows.batch).await;
    assert_nothing_arrives(&mut consumer).await;
    rows.assert_reported_alive([0, after, ROWS - 1]).await;

    earlier_arrived.admit(runtime);
    earlier_arrived.acknowledge_all(runtime);
    earlier.assert_each_answered_once(0..1).await;
    let first = ArrivedPart::sent_to(&mut consumer).await;
    assert_eq!(first.numbers, numbers(0..after));
    rows.assert_reported_alive([0, after, ROWS - 1]).await;
    let taken = TakenParts::from_owner_with_the_first(first, runtime, &mut consumer).await;
    rows.assert_reported_alive([taken.sent, ROWS - 1]).await;

    taken.answer_the_rest(runtime);
    for part in parts_of_all_rows(runtime).into_iter().skip(PARTS_OUT) {
        nervix_primitives::task::consume_budget().await;
        let arrived = ArrivedPart::sent_to(&mut consumer).await;
        assert_eq!(arrived.numbers, numbers(part));
        arrived.admit(runtime);
        arrived.acknowledge_all(runtime);
    }
    rows.assert_each_answered_once(0..ROWS).await;
    assert_relay_memory_is_back(runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// The relay has a consumer on its owner's own node beside the one on the other node. While the
/// local consumer still holds an earlier batch in the branch's one place, the next batch waits at
/// the local sender without sending keepalives or starting remote delivery. Once the local
/// consumer frees the place, the batch enters whole: the local consumer gets all of it at once,
/// and the remote forwarder delivers it in parts and reports every unadmitted row alive even while
/// the local consumer has not read the batch yet.
#[nervix_primitives::test]
async fn the_owner_reports_the_rows_after_a_part_while_its_own_consumer_holds_the_batch() {
    let (node, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let runtime = &node.runtime;
    let services = orders_consumed_by(runtime, &["node-2"]);
    let mut own_consumer = services
        .fanout
        .register_reader(&test_reader("local"), AckMode::Attached);
    commit_remote_ack_alive_interval(runtime, ALIVE_INTERVAL);
    let mut earlier = NumberedRows::new(0..1);
    publish_on_owner(runtime, &services, &earlier.batch).await;
    let fills = ArrivedPart::sent_to(&mut consumer).await;
    fills.admit(runtime);
    fills.acknowledge_all(runtime);

    let mut rows = NumberedRows::new(0..ROWS);
    let mut waiting = spawn_forward(runtime, &services, rows.batch.clone());
    assert_waits(&mut consumer, &mut waiting).await;
    let after = rows_in_a_part(runtime, 1);
    assert!(
        unconstrained(rows.completions[after].wait_for_progress())
            .now_or_never()
            .is_none(),
        "a local sender waiting behind its own consumer's batch does not suppress ACK TIMEOUT"
    );

    assert_consumes_the_rest(&mut own_consumer, 0..1).await;
    earlier.assert_each_answered_once(0..1).await;
    end_of(&mut waiting)
        .await
        .expect("both consumers now have room");
    let taken = TakenParts::from_the_relays_owner(runtime, &mut consumer).await;
    rows.assert_reported_alive([taken.sent, ROWS - 1]).await;

    assert_consumes_the_rest(&mut own_consumer, 0..ROWS).await;
    taken.answer_the_rest(runtime);
    for part in parts_of_all_rows(runtime).into_iter().skip(PARTS_OUT) {
        nervix_primitives::task::consume_budget().await;
        let arrived = ArrivedPart::sent_to(&mut consumer).await;
        assert_eq!(arrived.numbers, numbers(part));
        arrived.admit(runtime);
        arrived.acknowledge_all(runtime);
    }
    rows.assert_each_answered_once(0..ROWS).await;
    assert_relay_memory_is_back(runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// The batch of a branch goes to its relay's owner in parts, and the owner's node takes only the
/// first. The branch fails the rows after it for their source to send again. It succeeds the rows
/// the owner took, so their source sends none of them again.
#[nervix_primitives::test]
async fn a_branch_fails_only_the_rows_the_owner_of_its_relay_did_not_take() {
    let (node, services, mut owner) = node_forwarding_to_a_live_owner(Executor::default()).await;
    let runtime = &node.runtime;
    commit_body_bound(runtime, &owner, SHORT_BODY);
    let mut rows = NumberedRows::new(0..ROWS);
    let mut branch = branch_ingesting_orders(runtime, &services);
    let batch = rows.batch.attached();
    let mut dispatched = spawn(async move {
        branch
            .dispatch(batch, &crate::runtime::relay_sending::Departure::new())
            .await;
        Ok(())
    });

    let first = ArrivedPart::next(&mut owner, &mut dispatched).await;
    assert_eq!(first.numbers, numbers(0..HALF));
    commit_body_bound(runtime, &owner, NO_ROW);
    first.admit(runtime);
    first.acknowledge_all(runtime);
    end_of(&mut dispatched)
        .await
        .expect("the branch answers for its batch itself");

    rows.assert_each_refused(HALF..ROWS).await;
    rows.assert_each_answered_once(0..HALF).await;
    owner.stop_with_nothing_more().await;
}

/// The pairs of a correlator go to their relay's owner in parts, and the owner's node takes only
/// the first. The correlator fails the pairs after it for their sources to send again. It succeeds
/// the pairs the owner took, so their sources send none of them again.
#[nervix_primitives::test]
async fn a_correlator_fails_only_the_pairs_the_owner_of_its_relay_did_not_take() {
    let (node, services, mut owner) = node_forwarding_to_a_live_owner(Executor::default()).await;
    let runtime = &node.runtime;
    commit_body_bound(runtime, &owner, SHORT_BODY);
    let correlator = named::<ModelName>("pair_orders");
    let mut branch = branch_pairing_orders(runtime, &services, &correlator);
    let mut routes = RelayProcessorOutputsNode {
        routes: vec![RelayProcessorOutputNode {
            relay: named("orders"),
            construction: nervix_models::RouteConstruction::default(),
            flush_policy: None,
            pending: Vec::new(),
            flush_timer: BranchBufferTimer::default(),
            compiled_program: None,
            held: HeldBatchLine::of(runtime.executor(), HeldMemoryHolder::Buffers).buffer(),
        }],
    };
    let mut rows = NumberedRows::new(0..ROWS);
    let Ok(pairs) = rows.batch.attached().try_into_messages() else {
        panic!("the fixture gives each row its own sidecars");
    };
    let mut dispatched = spawn(async move {
        let context = CorrelatorOutputContext {
            branch: &mut branch,
            node_kind: ModelKind::Correlator,
            processor: &correlator,
            output_routes: &mut routes,
        };
        enqueue_correlator_output(context, 0, pairs, Timestamp::from_unix_nanos(1)).await;
        Ok(())
    });

    let first = ArrivedPart::next(&mut owner, &mut dispatched).await;
    assert_eq!(first.numbers, numbers(0..HALF));
    commit_body_bound(runtime, &owner, NO_ROW);
    first.admit(runtime);
    first.acknowledge_all(runtime);
    end_of(&mut dispatched)
        .await
        .expect("the correlator answers for its pairs itself");

    rows.assert_each_refused(HALF..ROWS).await;
    rows.assert_each_answered_once(0..HALF).await;
    owner.stop_with_nothing_more().await;
}

/// The records an error arm sends go to their relay's owner in parts once their route flushes them,
/// and the owner's node takes only the first. The route fails the messages of the records after it
/// for their source to send again, and reports those alone as cut by the domain's teardown. It
/// succeeds the messages whose records the owner took, so their source sends none of them again.
#[nervix_primitives::test]
async fn an_error_route_fails_only_the_messages_whose_records_the_owner_did_not_take() {
    let (node, services, mut owner) = node_forwarding_to_a_live_owner(Executor::default()).await;
    let runtime = &node.runtime;
    commit_body_bound(runtime, &owner, SHORT_BODY);
    let failing = NodeRef::new(ModelKind::Emitter, named::<ModelName>("notifications"));
    let route = test_plan(
        MessageErrorRouteKey {
            domain: domain("default"),
            node: failing.clone(),
            site: ErrorArmsSite::Node,
            arm: ErrorArmPosition::of_index(0),
            action: 0,
            error_relay: named("orders"),
        },
        MessageErrorRouteTarget { services },
        RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(3_600),
            max_batch_size: u64::MAX,
        },
    );
    let worker = runtime.install_message_error_route(&route);
    let mut rows = NumberedRows::new(0..ROWS);
    for (row, failed) in rows.batch.acks.iter().enumerate() {
        nervix_primitives::task::consume_budget().await;
        let delivery = MessageErrorDelivery {
            batch: NumberedRows::new(row..row + 1).batch.detached(),
            source_acks: vec![failed.attached()],
            work: None,
        };
        runtime
            .buffer_message_error_delivery(runtime.executor(), &route, &worker, delivery)
            .await
            .expect("the route takes the record");
    }

    // The teardown has the route send what it buffered.
    let teardown = {
        let runtime = runtime.clone();
        spawn(async move {
            runtime
                .stop_message_error_routes_for_domain(&domain("default"))
                .await
        })
    };
    let first = ArrivedPart::sent_to(&mut owner).await;
    assert_eq!(first.numbers, numbers(0..HALF));
    commit_body_bound(runtime, &owner, NO_ROW);
    // The records of an error arm ask for no answer beyond that.
    first.admit(runtime);
    let cut = timeout(HANG_GUARD, teardown)
        .await
        .expect("a route with nothing to wait for ends")
        .expect("the teardown joins");

    rows.assert_each_refused(HALF..ROWS).await;
    rows.assert_each_answered_once(0..HALF).await;
    let mut unsent = StopCuts::default();
    unsent.add(
        failing,
        StopCutKind::EmitterUndelivered,
        (ROWS - HALF).arch_into(),
    );
    assert_eq!(cut, unsent);
    owner.stop_with_nothing_more().await;
}

/// The bytes `memory` shows its node's relays hold.
fn held_by_relays(memory: &nervix_execution::HeldMemory) -> u64 {
    memory
        .report()
        .bytes_of(HeldMemoryHolder::Relays)
        .expect("a node shows what its relays hold")
}

/// A batch of ten numbered rows that a relay holds, and that relay's holds.
struct TenHeldRows {
    memory: nervix_execution::HeldMemory,
    relay: Arc<RelayHeldMessages>,
    batch: RelayRecordBatch,
    first_message: RelayMessagePosition,
}

impl TenHeldRows {
    fn new() -> Self {
        let memory = nervix_execution::HeldMemory::new();
        let relay = Arc::new(RelayHeldMessages::new(&memory));
        let NumberedRows { mut batch, .. } = NumberedRows::new(0..10);
        let hold =
            RelayHeldMessages::admit_local(&relay, batch.message_count(), batch.held_bytes())
                .expect("the relay is active");
        let first_message = hold.first();
        batch.relay_hold = Some(hold);
        Self {
            memory,
            relay,
            batch,
            first_message,
        }
    }

    /// The messages of the batch's rows at `rows`.
    fn messages(&self, rows: Range<u64>) -> RelayMessageSpan {
        self.first_message
            .offset(rows.start)
            .and_then(|first| first.span(rows.end - rows.start))
            .expect("the fixture's rows have positions")
    }
}

/// A relay holds each half of a cut batch for itself. It lets go of the rows that went with their
/// own half, and a DROP then finds the rows still here and no others.
#[test]
fn a_relay_holds_each_half_of_a_cut_batch_for_itself() {
    let ten = TenHeldRows::new();
    let (all, rest_messages) = (ten.messages(0..10), ten.messages(4..10));
    let TenHeldRows {
        memory,
        relay,
        batch,
        ..
    } = ten;
    let CutRelayBatch { first, rest } = batch.cut_after(4);
    assert_eq!(carried(&first.batch), numbers(0..4));
    assert_eq!(carried(&rest.batch), numbers(4..10));
    assert_eq!((first.acks.len(), rest.acks.len()), (4, 6));
    assert_eq!(
        held_by_relays(&memory),
        first.held_bytes() + rest.held_bytes(),
        "the relay counts each half by what its own rows carry"
    );
    let halves = [&first, &rest].map(|half| {
        let hold = half.relay_hold.as_ref().expect("the relay is active");
        hold.first()
    });
    assert_eq!(halves, [all.first(), rest_messages.first()]);

    drop(first);
    assert_eq!(
        held_by_relays(&memory),
        rest.held_bytes(),
        "the rows that went leave the relay without the rest"
    );
    assert_eq!(relay.discard(), [rest_messages]);
    drop(rest);
    assert_eq!(held_by_relays(&memory), 0);
}

/// A relay dropped before its batch is cut holds neither half: the DROP found every row already.
#[test]
fn a_dropped_relay_holds_neither_half_of_a_batch_cut_later() {
    let ten = TenHeldRows::new();
    let all = ten.messages(0..10);
    assert_eq!(ten.relay.discard(), [all]);
    let CutRelayBatch { first, rest } = ten.batch.cut_after(4);
    assert!(first.relay_hold.is_none());
    assert!(rest.relay_hold.is_none());
    assert_eq!(held_by_relays(&ten.memory), 0);
}
