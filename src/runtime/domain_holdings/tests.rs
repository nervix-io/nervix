//! What one reading of a node shows of each domain, unit by unit.

use arch_into::ArchInto as _;
use arrow_array::{ArrayRef, RecordBatch, UInt8Array};
use meticulous::ResultExt as _;
use nervix_execution::HeldBytes;
use nervix_models::{
    BufferMeasurement, ClusterNodeIncarnation, ClusterNodeName, DomainMemory, HeldMemoryHolder,
    Measured, ModelName, NodeMemoryReading, NodeSchedule, PhysicalMemoryClass, ServerDomainMemory,
    Timestamp, Unit,
};
use nervix_primitives::sync::StdArc;
use nonzero_ext::nonzero;
use prometheus::TextEncoder;

use super::*;
use crate::{
    metrics::MeasuredMemorySeries,
    runtime::{
        DomainRoutingSnapshot,
        state_memory::StateReading,
        test_fixtures::{
            counting_guest::CountingGuest, install_test_domain_execution, scheduled_statements,
        },
    },
    runtime_schema::{HeldArrowPool, RuntimeRecordBatch},
};

const MIB: u64 = 1_048_576;

/// The size of the one Arrow allocation of each batch of these tests.
const BATCH: u64 = 8 * MIB;

/// A graph that takes in whole numbers and sorts them.
const GRAPH: [&str; 6] = [
    "CREATE SCHEMA event (value I64)",
    "CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value integer)",
    "CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event",
    "CREATE RELAY incoming SCHEMA event UNPARAMETRIZED",
    "CREATE RELAY sorted SCHEMA event UNPARAMETRIZED",
    "CREATE REORDERER sorter FROM incoming BY SCHEMA event INHERIT value MAX TIME 1h \
     UNPARAMETRIZED TO sorted INHERIT ALL FLUSH IMMEDIATE",
];

/// A client library that keeps a queue nobody measures.
const FROM_PULSAR: [&str; 2] = [
    "CREATE PULSAR CLIENT broker CONFIG { addr = 'pulsar://127.0.0.1:6650', max_message_size = \
     5242880 }",
    "CREATE PULSAR TOPIC INGESTOR orders_in FROM broker TOPIC 'orders' SUBSCRIPTION 'orders' \
     OWNED BY INGESTOR START AT EARLIEST TYPE EXCLUSIVE MODE NO ACK ON QUIESCE SUSPEND DECODE \
     USING event_codec TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE",
];

/// A listener that measures every buffer it keeps data in.
const FROM_SYSLOG: [&str; 5] = [
    "CREATE SCHEMA line (message STRING)",
    "CREATE SYSLOG CODEC line_codec TO SCHEMA line",
    "CREATE RELAY lines SCHEMA line UNPARAMETRIZED",
    "CREATE SYSLOG CLIENT listener CONFIG { protocol = 'tcp', addr = '127.0.0.1:0' } INGESTOR { \
     max_message_size = '512', max_connections = '64' }",
    "CREATE SYSLOG LISTENER INGESTOR lines_in FROM listener MODE NO ACK ON QUIESCE SUSPEND DECODE \
     USING line_codec TO lines INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE",
];

fn domain(raw: &str) -> DomainName {
    DomainName::parse(raw).assured("a fixture domain is valid")
}

fn node(kind: ModelKind, raw: &str) -> NodeRef {
    let name = ModelName::parse(raw).assured("a fixture name is valid");
    NodeRef::new(kind, name)
}

/// The one unit of a graph node of these tests.
fn unit(domain: &DomainName, kind: ModelKind, raw: &str) -> DomainNodeUnitRef {
    DomainNodeUnitRef::new(
        DomainNodeRef::new(domain.clone(), node(kind, raw)),
        Unit::SINGLE,
    )
}

/// The nodes that `statements` create. A runtime outside any cluster runs a unit that no server
/// owns.
fn run_here(statements: &[&str]) -> Vec<NodeSchedule> {
    scheduled_statements(statements)
        .into_iter()
        .map(|scheduled| scheduled.placed_on(None, Vec::new()))
        .collect()
}

fn install(runtime: &Runtime, domain: &DomainName, nodes: Vec<NodeSchedule>) {
    install_test_domain_execution(runtime, domain, nodes, DomainRoutingSnapshot::default());
}

/// What `runtime` shows of `domain`, or nothing when it leaves it out.
fn reading(runtime: &Runtime, domain: &DomainName) -> Option<DomainUnitHoldings> {
    runtime
        .sample_held_memory(SampledDomains::One(domain))
        .domains
        .remove(domain)
}

/// What the one unit of the graph node holds, or nothing when the reading does not list it.
fn held_by(holdings: &DomainUnitHoldings, kind: ModelKind, raw: &str) -> Option<NodeHoldings> {
    let node = node(kind, raw);
    holdings
        .units
        .iter()
        .find(|row| row.unit.node == node)
        .map(|row| row.holdings.clone())
}

fn in_ram(measured: MeasuredMemory) -> Vec<PhysicalHoldings> {
    vec![PhysicalHoldings {
        memory: PhysicalMemoryId::HostRam,
        measured,
    }]
}

fn shared(bytes: u64) -> NodeHoldings {
    NodeHoldings {
        shared_bytes: bytes,
        ..NodeHoldings::NOTHING
    }
}

/// A batch of one allocation, which `maker` brought into the node.
fn batch(runtime: &Runtime, maker: &DomainNodeUnitRef) -> Arc<RuntimeRecordBatch> {
    let column: ArrayRef = StdArc::new(UInt8Array::from(vec![7; BATCH.arch_into()]));
    let input =
        RecordBatch::try_from_iter([("value", column)]).assured("the fixture batch has one column");
    let batch = RuntimeRecordBatch::from_record_batch(input.schema(), input)
        .assured("the fixture batch uses its own schema");
    batch.claim(&HeldArrowPool::new(runtime.unit_memory(maker)));
    Arc::new(batch)
}

/// A holder of a batch, until it is dropped.
struct Keeper {
    _batch: Arc<RuntimeRecordBatch>,
    _held: HeldBytes,
}

impl Keeper {
    fn of(runtime: &Runtime, unit: &DomainNodeUnitRef, batch: &Arc<RuntimeRecordBatch>) -> Self {
        let line = runtime.unit_memory(unit).line(HeldMemoryHolder::Relays);
        Self {
            _batch: batch.clone(),
            _held: line.hold_shared(batch.held_bytes()),
        }
    }
}

/// A relay's three batches, 24 MiB in all.
fn three_batches(runtime: &Runtime, relay: &DomainNodeUnitRef) -> Vec<Keeper> {
    let mut kept = Vec::new();
    for _ in 0..3 {
        kept.push(Keeper::of(runtime, relay, &batch(runtime, relay)));
    }
    kept
}

fn unmeasured(holdings: &NodeHoldings) -> Vec<&str> {
    holdings
        .buffers
        .iter()
        .filter(|buffer| matches!(buffer.measurement, BufferMeasurement::Unknown))
        .map(|buffer| buffer.buffer.as_str())
        .collect()
}

#[test]
fn an_unmeasured_queue_leaves_the_subtotal_of_its_domain_partial() {
    let runtime = Runtime::new();
    let orders = domain("orders");
    let relay = unit(&orders, ModelKind::Relay, "incoming");
    install(
        &runtime,
        &orders,
        run_here(&[&GRAPH[..], &FROM_PULSAR[..]].concat()),
    );
    let _kept = three_batches(&runtime, &relay);

    let holdings = reading(&runtime, &orders).assured("the domain runs on the node");
    assert_eq!(
        holdings.memories,
        in_ram(MeasuredMemory::AtLeast(25_165_824))
    );
    assert_eq!(
        held_by(&holdings, ModelKind::Relay, "incoming"),
        Some(shared(24 * MIB))
    );
    let ingestor = held_by(&holdings, ModelKind::Ingestor, "orders_in")
        .assured("the ingestor runs on the node");
    assert_eq!(ingestor.measured(), MeasuredMemory::AtLeast(0));
    assert!(
        unmeasured(&ingestor).contains(&"receive_queue"),
        "the queue is named: {ingestor:?}"
    );
    for buffer in &ingestor.buffers {
        assert_eq!(buffer.connector, "PULSAR");
        assert_eq!(buffer.entity, "TOPIC");
    }
}

#[test]
fn rabbitmq_buffer_limits_follow_the_active_delivery_mode() {
    use nervix_models::{BufferLimit, BufferLimitScope, BufferLimitUnit};

    let runtime = Runtime::new();
    let orders = domain("orders");
    let sources = [
        "CREATE RABBITMQ CLIENT broker CONFIG { addr = 'amqp://127.0.0.1:5672/%2f' } INGESTOR { \
         max_message_size = 1048576, no_ack_buffer_messages = 12 }",
        "CREATE RABBITMQ CLIENT default_broker CONFIG { addr = 'amqp://127.0.0.1:5672/%2f' } \
         INGESTOR { max_message_size = 1048576 }",
        "CREATE RABBITMQ QUEUE INGESTOR auto_in FROM broker QUEUE 'automatic' MODE NO ACK ON \
         QUIESCE SUSPEND DECODE USING event_codec TO incoming INHERIT ALL UNPARAMETRIZED FLUSH \
         IMMEDIATE",
        "CREATE RABBITMQ QUEUE INGESTOR default_in FROM default_broker QUEUE 'default' MODE NO \
         ACK ON QUIESCE SUSPEND DECODE USING event_codec TO incoming INHERIT ALL UNPARAMETRIZED \
         FLUSH IMMEDIATE",
        "CREATE RABBITMQ QUEUE INGESTOR ack_in FROM broker QUEUE 'acknowledged' MODE ACK PARALLEL \
         MAX 4 BATCH TIMEOUT 1s ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 200ms ON QUIESCE \
         SUSPEND DECODE USING event_codec TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE",
    ];
    install(
        &runtime,
        &orders,
        run_here(&[&GRAPH[..], &sources[..]].concat()),
    );
    let holdings = reading(&runtime, &orders).assured("the domain runs on the node");
    for (name, queue, read) in [("auto_in", 12, 1), ("default_in", 8, 1), ("ack_in", 4, 4)] {
        let ingestor = held_by(&holdings, ModelKind::Ingestor, name)
            .assured("the ingestor is scheduled on the node");
        for (name, amount) in [("receive_queue", queue), ("gathered_deliveries", read)] {
            let buffer = ingestor
                .buffers
                .iter()
                .find(|buffer| buffer.buffer == name)
                .assured("the declaration names this buffer");
            assert_eq!(buffer.measurement, BufferMeasurement::Unknown);
            assert_eq!(
                buffer.limits,
                [BufferLimit {
                    amount,
                    unit: BufferLimitUnit::Messages,
                    scope: BufferLimitScope::PerOwner,
                }]
            );
        }
    }
}

/// The figures an operator reads and those a scrape exposes come from the same reading.
#[test]
fn the_report_and_the_scrape_of_one_reading_show_the_same() {
    let runtime = Runtime::new();
    let orders = domain("orders");
    let relay = unit(&orders, ModelKind::Relay, "incoming");
    install(
        &runtime,
        &orders,
        run_here(&[&GRAPH[..], &FROM_PULSAR[..]].concat()),
    );
    let _kept = three_batches(&runtime, &relay);
    let sample = runtime.sample_held_memory(SampledDomains::One(&orders));
    let server = ClusterNodeName::parse("n1").assured("a fixture server is valid");

    let scrape = MeasuredMemorySeries {
        node: &server,
        held: &sample.node,
        states: &sample.states,
        domains: &sample.domains,
    };
    let text = TextEncoder::new()
        .encode_to_string(&scrape.families())
        .assured("the families of a scrape encode as text");
    for expected in [
        r#"nervix_domain_memory_measured_bytes{coverage="partial",domain="orders",memory_class="host",physical_node_id="n1"} 25165824"#,
        r#"nervix_ingestor_buffer_measurement_state{buffer="receive_queue",connector="PULSAR",domain="orders",entity="TOPIC",ingestor="orders_in",memory_class="host",physical_node_id="n1",state="unknown"} 1"#,
        "nervix_held_memory_bytes 25165824",
    ] {
        assert!(
            text.lines().any(|line| line == expected),
            "{expected} is missing in {text}"
        );
    }
    assert!(!text.contains("nervix_ingestor_buffer_measured_bytes{"));

    let holdings = sample.domains[&orders].by_graph_node();
    let node = NodeMemoryReading {
        incarnation: ClusterNodeIncarnation::new(1),
        observed_at: Timestamp::from_unix_nanos(1),
        held: sample.node,
        data_limit_bytes: nonzero!(1_073_741_824u64),
        available_ram_bytes: Measured::Value(1_073_741_824),
        control_groups: Measured::Value(Vec::new()),
    };
    let report = DomainMemory {
        plans: Vec::new(),
        crowded: Vec::new(),
        branches: Vec::new(),
        servers: BTreeMap::from([(server, ServerDomainMemory::Reported { node, holdings })]),
    };
    assert_eq!(
        report.totals(),
        BTreeMap::from([(
            PhysicalMemoryClass::Host,
            MeasuredMemory::AtLeast(25_165_824)
        )])
    );
    let lines = report
        .graph_nodes()
        .iter()
        .map(|node| node.text())
        .collect::<Vec<_>>();
    let ingestor = lines
        .iter()
        .find(|line| line.figure.starts_with("ingestor orders_in: "))
        .assured("the report lists the ingestor");
    assert_eq!(ingestor.figure, "ingestor orders_in: holds at least 0B");
    assert!(
        ingestor
            .details
            .iter()
            .any(|detail| detail.starts_with("PULSAR TOPIC receive_queue: not measured, ")),
        "the report names the queue: {ingestor:?}"
    );
}

#[test]
fn a_measured_buffer_shows_zero_while_it_is_empty_and_joins_the_subtotal_as_it_fills() {
    let runtime = Runtime::new();
    let orders = domain("orders");
    let relay = unit(&orders, ModelKind::Relay, "incoming");
    let listener = unit(&orders, ModelKind::Ingestor, "lines_in");
    install(
        &runtime,
        &orders,
        run_here(&[&GRAPH[..], &FROM_SYSLOG[..]].concat()),
    );
    let _kept = three_batches(&runtime, &relay);
    let frames = |holdings: &DomainUnitHoldings| {
        let ingestor = held_by(holdings, ModelKind::Ingestor, "lines_in")
            .assured("the ingestor runs on the node");
        assert_eq!(
            unmeasured(&ingestor),
            Vec::<&str>::new(),
            "a Syslog listener measures each of its buffers"
        );
        let assembly = ingestor
            .buffers
            .iter()
            .find(|buffer| buffer.buffer == "frame_assembly")
            .assured("the listener declares the buffer it assembles frames in");
        (assembly.measurement, ingestor.own_bytes)
    };

    let empty = reading(&runtime, &orders).assured("the domain runs on the node");
    assert_eq!(empty.memories, in_ram(MeasuredMemory::Exactly(25_165_824)));
    assert_eq!(
        frames(&empty),
        (BufferMeasurement::Measured { bytes: 0 }, 0)
    );

    let assembling = runtime
        .buffer_memory(&listener, nervix_models::SYSLOG_FRAME_ASSEMBLY)
        .line(HeldMemoryHolder::Ingest)
        .hold(2 * MIB);
    let filled = reading(&runtime, &orders).assured("the domain runs on the node");
    assert_eq!(filled.memories, in_ram(MeasuredMemory::Exactly(27_262_976)));
    // The buffer is part of what its ingestor holds, not a second copy of it.
    assert_eq!(
        frames(&filled),
        (BufferMeasurement::Measured { bytes: 2 * MIB }, 2 * MIB)
    );

    drop(assembling);
    assert_eq!(reading(&runtime, &orders), Some(empty));
}

/// One 8 MiB allocation that a relay and a reorderer keep, each letting go in turn.
#[test]
fn a_batch_two_units_keep_counts_for_both_and_once_for_the_domain() {
    #[derive(Debug, PartialEq)]
    struct Figures {
        relay: NodeHoldings,
        sorter: NodeHoldings,
        domain: MeasuredMemory,
    }
    let runtime = Runtime::new();
    let orders = domain("orders");
    let relay = unit(&orders, ModelKind::Relay, "incoming");
    let sorter = unit(&orders, ModelKind::Reorderer, "sorter");
    install(&runtime, &orders, run_here(&GRAPH));
    let figures = || {
        let holdings = reading(&runtime, &orders).assured("the domain runs on the node");
        let of = |kind, raw| held_by(&holdings, kind, raw).assured("the unit runs on the node");
        let [in_ram] = holdings.memories.as_slice() else {
            panic!("everything the graph holds is in the RAM of its server");
        };
        Figures {
            relay: of(ModelKind::Relay, "incoming"),
            sorter: of(ModelKind::Reorderer, "sorter"),
            domain: in_ram.measured,
        }
    };
    let nothing = || Figures {
        relay: NodeHoldings::NOTHING,
        sorter: NodeHoldings::NOTHING,
        domain: MeasuredMemory::NOTHING,
    };
    assert_eq!(
        figures(),
        nothing(),
        "a unit that holds nothing is listed all the same"
    );

    let arrived = batch(&runtime, &relay);
    let in_relay = Keeper::of(&runtime, &relay, &arrived);
    let in_sorter = Keeper::of(&runtime, &sorter, &arrived);
    drop(arrived);
    assert_eq!(
        figures(),
        Figures {
            relay: shared(BATCH),
            sorter: shared(BATCH),
            domain: MeasuredMemory::Exactly(BATCH),
        }
    );

    // The last holder keeps it by reference as before. What it holds alone stays nothing, so the
    // bytes never move into a figure that a limit applies to.
    drop(in_relay);
    assert_eq!(
        figures(),
        Figures {
            relay: NodeHoldings::NOTHING,
            sorter: shared(BATCH),
            domain: MeasuredMemory::Exactly(BATCH),
        }
    );

    drop(in_sorter);
    assert_eq!(figures(), nothing());
}

#[test]
fn a_unit_that_left_shows_what_it_still_holds_and_no_connector() {
    let runtime = Runtime::new();
    let orders = domain("orders");
    let ingestor = unit(&orders, ModelKind::Ingestor, "orders_in");
    install(
        &runtime,
        &orders,
        run_here(&[&GRAPH[..], &FROM_PULSAR[..]].concat()),
    );
    let taken_in = runtime
        .unit_memory(&ingestor)
        .line(HeldMemoryHolder::Ingest)
        .hold(MIB);
    // The statement that drops the ingestor changes the graph while a payload is still on its way.
    install(&runtime, &orders, run_here(&GRAPH));

    let holdings = reading(&runtime, &orders).assured("the domain runs on the node");
    assert_eq!(holdings.memories, in_ram(MeasuredMemory::Exactly(MIB)));
    assert_eq!(
        held_by(&holdings, ModelKind::Ingestor, "orders_in"),
        Some(NodeHoldings {
            own_bytes: MIB,
            ..NodeHoldings::NOTHING
        })
    );

    drop(taken_in);
    let holdings = reading(&runtime, &orders).assured("the domain runs on the node");
    assert_eq!(held_by(&holdings, ModelKind::Ingestor, "orders_in"), None);
}

#[test]
fn a_unit_another_server_runs_is_listed_only_for_what_it_holds_here() {
    let runtime = Runtime::new();
    let orders = domain("orders");
    let sorter = unit(&orders, ModelKind::Reorderer, "sorter");
    // The fixture gives every unit to a server that this runtime is not.
    install(&runtime, &orders, scheduled_statements(&GRAPH));
    assert_eq!(
        reading(&runtime, &orders),
        None,
        "the domain runs nothing here and holds nothing here"
    );

    let copy = Keeper::of(&runtime, &sorter, &batch(&runtime, &sorter));
    let holdings = reading(&runtime, &orders).assured("the domain holds something here");
    assert_eq!(
        holdings,
        DomainUnitHoldings {
            memories: in_ram(MeasuredMemory::Exactly(BATCH)),
            units: vec![UnitHoldings {
                unit: NodeUnitRef::new(node(ModelKind::Reorderer, "sorter"), Unit::SINGLE),
                memory: PhysicalMemoryId::HostRam,
                holdings: shared(BATCH),
            }],
        }
    );
    drop(copy);
}

#[test]
fn a_stopped_domain_shows_only_what_it_still_holds() {
    let runtime = Runtime::new();
    let orders = domain("orders");
    let relay = unit(&orders, ModelKind::Relay, "incoming");
    install_test_domain_execution(
        &runtime,
        &orders,
        run_here(&[&GRAPH[..], &FROM_PULSAR[..]].concat()),
        DomainRoutingSnapshot {
            passive_only: true,
            ..DomainRoutingSnapshot::default()
        },
    );
    assert_eq!(reading(&runtime, &orders), None);

    let _kept = Keeper::of(&runtime, &relay, &batch(&runtime, &relay));
    let holdings = reading(&runtime, &orders).assured("the domain holds something here");
    // It runs no connector, so nothing about it is unknown.
    assert_eq!(holdings.memories, in_ram(MeasuredMemory::Exactly(BATCH)));
    assert_eq!(holdings.units.len(), 1);
}

#[test]
fn a_reading_shows_the_domains_it_is_asked_for() {
    let runtime = Runtime::new();
    let orders = domain("orders");
    let payments = domain("payments");
    let mut kept = Vec::new();
    for domain in [&orders, &payments] {
        let relay = unit(domain, ModelKind::Relay, "incoming");
        install(&runtime, domain, run_here(&GRAPH));
        kept.push(Keeper::of(&runtime, &relay, &batch(&runtime, &relay)));
    }
    let shown = |sampled| {
        let sample = runtime.sample_held_memory(sampled);
        assert_eq!(
            sample.node.total_bytes,
            2 * BATCH,
            "the node's own total covers every domain"
        );
        sample.domains.into_keys().collect::<Vec<_>>()
    };
    assert_eq!(shown(SampledDomains::None), Vec::<DomainName>::new());
    assert_eq!(
        shown(SampledDomains::One(&orders)),
        std::slice::from_ref(&orders)
    );
    assert_eq!(shown(SampledDomains::All), [orders.clone(), payments]);
    let of_orders = reading(&runtime, &orders).assured("the domain runs on the node");
    assert_eq!(of_orders.memories, in_ram(MeasuredMemory::Exactly(BATCH)));
}

/// A model session several inferencers share belongs to no one of them.
#[test]
fn what_graph_nodes_hold_together_counts_for_the_domain_and_for_no_unit() {
    let runtime = Runtime::new();
    let orders = domain("orders");
    install(&runtime, &orders, run_here(&GRAPH));
    let _together = runtime
        .domain_memory(&orders)
        .line(HeldMemoryHolder::State)
        .hold(5 * MIB);
    let holdings = reading(&runtime, &orders).assured("the domain runs on the node");
    assert_eq!(holdings.memories, in_ram(MeasuredMemory::Exactly(5 * MIB)));
    for row in &holdings.units {
        assert_eq!(row.holdings, NodeHoldings::NOTHING, "{:?}", row.unit);
    }
}

/// Each limit stands beside the fullest copy it applies to, and an unlimited processor has none.
#[nervix_primitives::test]
async fn a_processor_shows_each_limit_of_its_statement_beside_its_use() {
    let runtime = Runtime::new();
    let orders = domain("orders");
    let processors = [
        "CREATE WINDOW PROCESSOR per_minute FROM incoming WIDTH 100 MESSAGES STEP 100 MESSAGES \
         MAX STATE SIZE 4MiB UNPARAMETRIZED TO sorted SET value = COUNT(input.value)",
        "CREATE WINDOW PROCESSOR without_limit FROM incoming WIDTH 100 MESSAGES STEP 100 MESSAGES \
         UNPARAMETRIZED TO sorted SET value = COUNT(input.value)",
        "CREATE WASM PROCESSOR guest FROM incoming USING RESOURCE guest VERSION 1 FILE \
         'guest.wasm' MAX FUEL 1000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO \
         sorted SET value = value ON REJECTED STATE PRESERVE",
        "CREATE SCHEMA vectors (vector ARRAY<F32, 2>)",
        "CREATE SCHEMA scores (score ARRAY<F32, 1>)",
        "CREATE SCHEMA running (total ARRAY<F32, 2>)",
        "CREATE RELAY features SCHEMA vectors UNPARAMETRIZED",
        "CREATE RELAY scored SCHEMA scores UNPARAMETRIZED",
        "CREATE INFERENCER sums FROM features USING RESOURCE inference VERSION 1 FILE \
         'models/running_sum.onnx' WORKING MEMORY RELEASED INPUTS { 'features' DENSE \
         TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.total } STATE \
         SCHEMA running INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE \
         TENSOR<F32>[2] } OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] } UNPARAMETRIZED TO scored \
         SET score = score FLUSH IMMEDIATE",
    ];
    install(
        &runtime,
        &orders,
        run_here(&[&GRAPH[..], &processors[..]].concat()),
    );
    let limited = |kind, raw| {
        let holdings = reading(&runtime, &orders).assured("the domain runs on the node");
        held_by(&holdings, kind, raw)
            .assured("the processor runs on the node")
            .limited
    };
    let used = |resource, limit_bytes, copies, used_bytes, fullest_bytes| LimitedUse {
        resource,
        limit_bytes,
        copies,
        used_bytes,
        fullest_bytes,
    };
    use LimitedResource::{CarriedState, GuestMemory, GuestTables, WindowState};
    assert_eq!(
        limited(ModelKind::WindowProcessor, "per_minute"),
        [used(WindowState, 4 * MIB, 0, 0, 0)],
        "no copy runs yet"
    );
    assert_eq!(limited(ModelKind::WindowProcessor, "without_limit"), []);
    assert_eq!(limited(ModelKind::Reorderer, "sorter"), []);
    assert_eq!(
        limited(ModelKind::Inferencer, "sums"),
        [used(CarriedState, 8, 0, 0, 0)]
    );
    assert_eq!(
        limited(ModelKind::WasmProcessor, "guest"),
        [
            used(GuestMemory, 64 * MIB, 0, 0, 0),
            used(GuestTables, 32_768, 0, 0, 0),
        ]
    );

    let window =
        runtime.unit_state_observations(unit(&orders, ModelKind::WindowProcessor, "per_minute"));
    let copies = [MIB, 3 * MIB].map(|bytes| {
        window.observe(StateReading::Kept, move |measure| {
            measure.add_private(bytes);
        })
    });
    // A copy may count more against its limit than it keeps.
    let counting = window.observe(StateReading::Kept, |measure| {
        measure.add_private(MIB);
        measure.count_against_limit(2 * MIB);
    });
    // What a branch waits with and a copy that a save keeps are no part of the limited state.
    let beside = [StateReading::Waiting, StateReading::Captured]
        .map(|reading| window.observe(reading, |measure| measure.add_private(64 * MIB)));
    assert_eq!(
        limited(ModelKind::WindowProcessor, "per_minute"),
        [used(WindowState, 4 * MIB, 3, 6 * MIB, 3 * MIB)]
    );
    drop((copies, counting, beside));

    let processor = unit(&orders, ModelKind::WasmProcessor, "guest");
    let executor = runtime.executor_for_unit(&processor);
    let tally = runtime
        .wasm_guest_tally(WasmGuestUnit {
            domain: orders.clone(),
            processor: processor.entity.node.identifier.clone(),
            unit: processor.unit,
        })
        .await;
    let guest = CountingGuest::compile(&executor, "i32.const 0", "i32.const 0").await;
    let live = guest.instance(&executor).await.counted_in(tally);
    assert_eq!(
        limited(ModelKind::WasmProcessor, "guest"),
        [
            used(GuestMemory, 64 * MIB, 1, 65_536, 65_536),
            used(GuestTables, 32_768, 1, 0, 0),
        ],
        "the fixture's guest starts with one page of memory and no table"
    );
    let holdings = reading(&runtime, &orders).assured("the domain runs on the node");
    let held = held_by(&holdings, ModelKind::WasmProcessor, "guest")
        .assured("the processor runs on the node");
    assert!(
        held.own_bytes >= 65_536,
        "the memory of a guest is part of what its processor holds: {held:?}"
    );
    drop(live);
    assert_eq!(
        limited(ModelKind::WasmProcessor, "guest"),
        [
            used(GuestMemory, 64 * MIB, 0, 0, 0),
            used(GuestTables, 32_768, 0, 0, 0),
        ]
    );
}
