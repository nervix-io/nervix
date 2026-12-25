//! What a running emitter releases when a drop destroys it while it still works on a batch.
//!
//! Layer: test harness.
//! - **Owns.** The fixture that runs the task of one planned emitter, and what a drop answers and
//!   tells the sources of the rows the task took from its relay and has not answered yet, wherever
//!   the task holds them.
//! - **Depends on.** The Plexus parser, the domain's planner, the emitter task with the drop handle
//!   and the stop command its coordinator holds, the domain's flush commands, the relay that feeds
//!   the task, the failure and retry the task publishes for the node, the node's runtime events,
//!   the host's resolver, the executor whose permits a test keeps busy and whose memory a client
//!   delivery holds while it waits for a consumer, and the places a client's `MAX REQUESTS` gives
//!   the node.
//! - **Must not know.** How a connector encodes or sends a record, beyond that memory and those
//!   places, or how a statement reaches a drop.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{future::Future, num::NonZeroU32, time::Duration};

use nervix_models::{DomainNodeRef, Model, NodeRef, ScheduledDomain};
use nervix_primitives::time::{Instant, timeout};

use super::*;
use crate::{
    runtime::{
        emitter_supervision::EmitterInput,
        events::{RuntimeErrorEvent, RuntimeEvent},
        shared_clients::LeasedPooledClient,
        test_fixtures::{
            FilledCpuPlace, assert_no_runtime_events, domain, emitter_context, input_batch_with,
            install_committed_test_domain_revision, install_unpaced_test_domain, named,
            nonzero_capacity, offloaded_vm_settings, publish_state_identity, scheduled_model,
            single_worker_executor,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome},
    runtime_schema::test_runtime_row,
};

/// How long a test waits for something that happens as soon as the task runs.
pub(super) const OBSERVATION: Duration = Duration::from_secs(10);

/// The deadline of the stop a test asks for, which no drain a test ends reaches.
const STOP_DEADLINE: Duration = Duration::from_secs(600);

/// What every fixture domain declares beside the emitter a test writes. The relay `settings`
/// materializes state and holds none until a test publishes it, and no client reaches a
/// destination: every host a client names ends in `.invalid`, and the node has no resolver unless a
/// test gives it the host's, so a connector that dials by name either never opens or finds no such
/// host.
const DOMAIN: [&str; 10] = [
    "CREATE SCHEMA order (tenant STRING, amount I64, divisor I64);",
    "CREATE SCHEMA setting (label STRING);",
    "CREATE WIRE JSON SCHEMA order_wire MODE STRICT (tenant string, amount integer, divisor \
     integer);",
    "CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA order;",
    "CREATE RELAY orders SCHEMA order UNPARAMETRIZED;",
    "CREATE RELAY settings SCHEMA setting UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY \
     TIMESTAMP;",
    "CREATE HTTP CLIENT api CONFIG { 'endpoint' = 'http://destination.invalid', 'timeout_ms' = \
     1000 };",
    "CREATE RABBITMQ CLIENT exchanges CONFIG { 'addr' = 'amqp://destination.invalid:5672' };",
    "CREATE SQS CLIENT queues CONFIG { 'endpoint' = 'http://destination.invalid', 'region' = \
     'us-east-1', 'access_key_id' = 'fixture', 'secret_access_key' = 'fixture', 'timeout_ms' = \
     1000 };",
    "CREATE CLICKHOUSE CLIENT warehouse MAX REQUESTS 1 CONFIG { 'addr' = \
     'http://destination.invalid:8123', 'timeout_ms' = 1000 };",
];

/// A client emitter nobody reads, whose batches wait in its buffer for a flush cadence no test
/// reaches: the first publish of a batch is the one a test starts.
const A_CLIENT_THAT_HOLDS_ITS_BATCHES: &str =
    "CREATE CLIENT CONSUMER EMITTER published FROM orders TO SCHEMA order MODE ACK SEQUENTIAL ACK \
     TIMEOUT 10m RETRY POLICY BACKOFF 10m MAX 10m INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB \
     FLUSH EACH 10m MAX BATCH SIZE 1MiB;";

/// One emitter named `published` that reads the relay `orders`, and what its programs run on.
pub(super) struct EmitterSetup<'a> {
    statement: &'a str,
    pub(super) executor: Executor,
    /// The settings the emitter's own programs run with.
    vm: nervix_vm::VmSettings,
    /// The settings the programs of its error arms run with.
    pub(super) arms_vm: nervix_vm::VmSettings,
    /// The node's resolver, absent for a node that has none.
    dns: Option<nervix_dns::DnsResolver>,
}

/// The running task of a planned emitter, and the relay that feeds it.
pub(super) struct RunningEmitter {
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    executor: Executor,
    pub(super) schema: Arc<CompiledSchema>,
    pub(super) orders: RelayBoundaryFanout,
    counters: Arc<NodeQuiesceCounters>,
    /// What the emitter holds and has not finished, as its task publishes it for the node.
    held: Arc<EmitterHeldMessages>,
    /// Where the node keeps what the emitter's task publishes.
    key: DomainNodeUnitRef,
    pub(super) task: ScheduledEmitterTask,
    /// The end of the domain's execution, which every task of it hears.
    pub(super) shutdown: watch::Sender<bool>,
}

/// Where the task tells the stop a test asked for how its drain ended.
type StopAnswer = nervix_primitives::sync::oneshot::Receiver<EmitterRuntimeResult<()>>;

/// What starts the publish a test drops a client emitter in.
#[derive(Clone, Copy)]
enum PublishStart {
    /// The buffer releases the batch on its own, as it reaches its flush boundary or its flush
    /// deadline passes.
    Buffer,
    /// A stop drains what the emitter holds.
    Stop,
    /// A flush command, which a drain or an alteration of the domain asks for, publishes what the
    /// emitter holds.
    FlushCommand,
    /// The relay the emitter reads ends, and the emitter flushes everything it holds.
    EndedRelay,
}

/// One row the fixture delivered: what its source hears, and the share another consumer of the
/// relay still owes, which keeps the source waiting however often the emitter answers its own.
pub(super) struct DeliveredRow {
    pub(super) completion: AckCompletion,
    pub(super) other_consumer: AckSet,
}

/// One row of the relay `orders`.
#[derive(Clone, Copy)]
pub(super) struct Order {
    amount: i64,
    divisor: i64,
}

impl Order {
    pub(super) const fn with_amount(amount: i64) -> Self {
        Self { amount, divisor: 2 }
    }
}

/// A row every program of the fixtures evaluates.
pub(super) const PLAIN: Order = Order {
    amount: 6,
    divisor: 2,
};

/// A row whose division fails, which a program reports as an error of that row.
const INDIVISIBLE: Order = Order {
    amount: 6,
    divisor: 0,
};

/// Runs `test`, and the emitter task it starts, on a thread with the stack a node gives each of its
/// own runtime workers, which run an emitter's task there. An unoptimized build keeps a copy of every
/// future the task's loop awaits in the frame of that loop, which leaves too little of a test
/// thread's stack for the programs and arms a batch runs.
pub(super) fn on_a_node_worker_stack(test: impl Future<Output = ()> + Send + 'static) {
    let stack = usize::try_from(nervix_execution::RuntimeThreadStackSize::default_bytes().as_u64())
        .assured("the declared worker stack fits the address space");
    let worker = nervix_primitives::thread::Builder::new()
        .stack_size(stack)
        .spawn(move || {
            nervix_primitives::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .assured("the test runtime starts")
                .block_on(test);
        })
        .assured("the thread of the test starts");
    if let Err(failure) = worker.join() {
        std::panic::resume_unwind(failure);
    }
}

fn parsed(source: &str) -> Model {
    let statement = nervix_plexus::server_statement::parse_server_statement(source)
        .assured("the fixture writes valid Plexus");
    let nervix_models::Statement::Create(create) = statement else {
        panic!("the fixture only creates models");
    };
    create
        .body
        .try_map_resource_versions(|resource, _| Err(resource.clone()))
        .assured("the fixture binds no resource")
}

impl<'a> EmitterSetup<'a> {
    /// The emitter `statement` creates, whose programs all run inline.
    pub(super) fn new(statement: &'a str) -> Self {
        Self {
            statement,
            executor: single_worker_executor(),
            vm: nervix_vm::VmSettings::default(),
            arms_vm: nervix_vm::VmSettings::default(),
            dns: None,
        }
    }

    /// The same emitter on a node with the host's resolver, as every running node has one: its
    /// connectors open, and then find that the hosts their clients name do not exist.
    async fn resolving(mut self) -> Self {
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .assured("the host's resolver configuration loads");
        self.dns = Some(dns);
        self
    }

    /// Plans the emitter with its domain and starts its task, as an installation does.
    pub(super) async fn start(self) -> RunningEmitter {
        let Self {
            statement,
            executor,
            vm,
            arms_vm,
            dns,
        } = self;
        let domain = domain("edge");
        let emitter = named::<EmitterName>("published");
        let orders = named::<RelayName>("orders");
        let settings = named::<RelayName>("settings");
        let mut runtime_settings = RuntimeSettings::default();
        runtime_settings.vm = vm;
        let runtime = Runtime::with_environment(
            RuntimeEnvironment {
                dns,
                ..RuntimeEnvironment::transient(executor.clone())
            },
            runtime_settings,
        )
        .assured("the test executor is valid");

        let mut nodes = Vec::new();
        for source in DOMAIN {
            nodes.push(scheduled_model(parsed(source)));
        }
        nodes.push(scheduled_model(parsed(statement)));
        let scheduled = ScheduledDomain::new(domain.clone(), nodes, Vec::new());
        let revision = ExecutionRevision::from_scheduled(&scheduled)
            .assured("the fixture schedules a complete domain revision");
        let surfaces = runtime
            .activate_domain_surfaces(&domain, &revision.activation)
            .await
            .assured("the fixture's codec compiles");

        let mut routing = DomainRoutingSnapshot::default();
        for relay in revision.activation.relays.values() {
            routing
                .relay_schemas
                .insert(relay.name.clone(), relay.schema.clone());
            routing
                .relay_parametrizations
                .insert(relay.name.clone(), relay.parametrization.clone());
            if relay.materialized {
                routing.materialized_stream_specs.insert(
                    relay.name.clone(),
                    RuntimeMaterializedRelaySpec::new(
                        relay.schema.arrow_schema(),
                        VmSchemaSensitivity::default(),
                        relay.parametrization.clone(),
                    ),
                );
            }
        }
        let schema = routing
            .relay_schemas
            .get(&orders)
            .cloned()
            .assured("the fixture declares the relay the emitter reads");
        let arms = ErrorArmsSpecs::from_scheduled_nodes(
            &domain,
            &scheduled.schedule.nodes,
            &revision.activation,
        )
        .assured("the fixture's error arms are planned");
        routing.error_arms = Arc::new(
            BoundErrorArms::bind(
                arms,
                MessageErrorRouteBindingContext {
                    immediate_minimum: nervix_models::DataPlaneSettings::default()
                        .immediate_flush_minimum(),
                    vm_settings: arms_vm,
                    counters: &MessageErrorCounters::default(),
                    relay_services: &HashMap::default(),
                    materialized_stream_specs: &HashMap::default(),
                    lookups: &HashMap::default(),
                    udfs: &UdfExecutor::default(),
                },
            )
            .assured("the fixture's error arms compile"),
        );
        // The relay's state has its place on this node, so a read finds it absent rather than
        // unplaced.
        publish_state_identity(&runtime, &domain, ModelKind::Relay, &settings);
        routing.materialized_stream_reads = runtime.materialized_relay_publications(
            &domain,
            &routing.materialized_stream_specs,
            &HashMap::default(),
        );
        install_unpaced_test_domain(&runtime, &domain);
        install_committed_test_domain_revision(&runtime, &domain, revision.clone(), routing);

        let plan = revision
            .emitters
            .emitter(&emitter)
            .assured("the fixture schedules the emitter")
            .as_ref()
            .clone();
        let routing = runtime
            .domain_routing(&domain)
            .assured("the fixture installed its domain's routing")
            .load_full();
        let deps = runtime
            .emitter_task_deps(
                ExecutionBuildDeps::from_routing(&domain, &routing, vm),
                &plan,
            )
            .assured("the fixture's relay gives the emitter its input");
        let (shutdown, _) = watch::channel(false);
        let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(4));
        runtime.inner.relay_boundary_fanouts.insert(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, orders.clone()),
            fanout.clone(),
        );
        let fan_in =
            RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
        let task = runtime
            .spawn_emitter_task(
                EmitterTaskBuildDeps {
                    domain: &domain,
                    shutdown_tx: &shutdown,
                    codecs: &surfaces.codecs,
                    deps,
                },
                plan,
                Unit::SINGLE,
                vec![EmitterInput {
                    relay: orders,
                    relay_unit: None,
                    fan_in,
                }],
            )
            .assured("the planned emitter starts");
        let counters = runtime.unit_quiesce_counters(
            &domain,
            NodeUnitRef::new(NodeRef::new(ModelKind::Emitter, &emitter), Unit::SINGLE),
        );
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Emitter, emitter),
            Unit::SINGLE,
        );
        let held = runtime
            .inner
            .emitter_buffers
            .get(&key)
            .map(|held| Arc::clone(held.value()))
            .assured("a started emitter publishes what it holds for its node");
        RunningEmitter {
            runtime,
            domain,
            executor,
            schema,
            orders: fanout,
            counters,
            held,
            key,
            task,
            shutdown,
        }
    }
}

impl RunningEmitter {
    /// Delivers `orders` as one batch, each row with a source of its own.
    pub(super) async fn deliver(&self, orders: &[Order]) -> Vec<DeliveredRow> {
        let (batch, rows) = self.batch_of(orders);
        assert!(
            self.orders
                .consumers()
                .runtime_consumer_broadcast_for_mode(AckMode::Attached)
                .broadcast(batch)
                .await
                .is_ok(),
            "the emitter reads the relay"
        );
        rows
    }

    /// One batch of `orders`, each row with a source of its own.
    pub(super) fn batch_of(&self, orders: &[Order]) -> (RelayRecordBatch, Vec<DeliveredRow>) {
        let mut rows = Vec::with_capacity(orders.len());
        let mut messages = Vec::with_capacity(orders.len());
        for order in orders {
            let (other_consumer, completion) = AckSet::root();
            messages.push(RelayMessage {
                key: None,
                record: test_runtime_row([
                    (
                        "tenant".to_string(),
                        RuntimeValue::String("acme".to_string()),
                    ),
                    ("amount".to_string(), RuntimeValue::I64(order.amount)),
                    ("divisor".to_string(), RuntimeValue::I64(order.divisor)),
                ]),
                acks: other_consumer.attached(),
            });
            rows.push(DeliveredRow {
                completion,
                other_consumer,
            });
        }
        let batch = RelayRecordBatch::from_messages(self.schema.clone(), messages)
            .assured("the fixture's rows match its schema");
        (batch, rows)
    }

    /// Waits until `reached` holds, which the task brings about without anything else happening.
    pub(super) async fn wait_until(&self, what: &str, reached: impl Fn(&Self) -> bool) {
        let reaching = async {
            while !reached(self) {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::task::yield_now().await;
            }
        };
        assert!(
            timeout(OBSERVATION, reaching).await.is_ok(),
            "{what} within the observation window"
        );
    }

    /// Waits until a program of the emitter waits for the data-path permit the test holds, behind
    /// the job the fill queued itself.
    pub(super) async fn wait_until_a_program_waits(&self) {
        self.wait_until("a program waits for the held permit", |emitter| {
            emitter.executor.snapshot().data_path.waiting >= 2
        })
        .await;
    }

    /// The failure the emitter shows and the retry it waits for, which its task publishes for the
    /// node once it runs.
    fn status(&self) -> Arc<task_status::TaskStatus<EmitterRetryStatus>> {
        self.runtime
            .inner
            .emitter_statuses
            .get(&self.key)
            .map(|status| Arc::clone(status.value()))
            .assured("a running emitter publishes its failures for its node")
    }

    /// Waits until the emitter holds `messages` messages it has not finished.
    async fn wait_until_it_holds(&self, messages: usize) {
        self.wait_until("the emitter holds the delivered records", |emitter| {
            emitter.held.held() == messages
        })
        .await;
    }

    /// Starts the publish `start` names, and answers where the task tells a stop how its drain
    /// ended, for a stop.
    async fn start_publishing(&self, start: PublishStart) -> Option<StopAnswer> {
        match start {
            PublishStart::Buffer => None,
            PublishStart::Stop => Some(self.request_stop().await),
            PublishStart::FlushCommand => {
                self.request_a_flush_command();
                None
            }
            PublishStart::EndedRelay => {
                self.orders
                    .consumers()
                    .runtime_consumer_broadcast_for_mode(AckMode::Attached)
                    .close_receivers();
                None
            }
        }
    }

    /// Asks the task to stop as a planned operation does, by a deadline no test reaches, and
    /// answers where the task tells the stop how its drain ended.
    async fn request_stop(&self) -> StopAnswer {
        let (response, answer) = nervix_primitives::sync::oneshot::channel();
        let deadline = Instant::now() + STOP_DEADLINE;
        assert!(
            self.task
                .commands
                .send(EmitterTaskCommand::Stop { deadline, response })
                .await
                .is_ok(),
            "the running task takes its stop"
        );
        self.task.stop_signal.send_replace(Some(deadline));
        answer
    }

    /// Asks the domain's every graph node to publish what it holds, as a drain or an alteration of
    /// the domain does.
    fn request_a_flush_command(&self) {
        self.runtime.force_flush_domain(&self.domain);
    }

    /// Drops the emitter as the coordinator of a `DROP` does and answers what it released as done.
    async fn drop_it(self) -> entity_drop::DiscardedWorkCounts {
        let wait = self.runtime.graceful_task_stop();
        timeout(OBSERVATION, self.task.discard(wait))
            .await
            .assured("the drop waits for nothing the emitter holds")
            .assured("the running task answers the drop before it ends")
    }
}

/// What a drop reports when it released `records` records as done.
fn undelivered(records: u64) -> entity_drop::DiscardedWorkCounts {
    let mut released = entity_drop::DiscardedWorkCounts::default();
    released.add(DiscardedWorkKind::UndeliveredRecords, records);
    released
}

/// Checks that the emitter answered its share of every row as done, exactly once: the source still
/// waits for the relay's other consumer, and hears the row done once that consumer has answered.
async fn assert_each_row_released_once(rows: Vec<DeliveredRow>) {
    for (row, delivered) in rows.into_iter().enumerate() {
        let DeliveredRow {
            completion,
            other_consumer,
        } = delivered;
        let mut heard = std::pin::pin!(completion.wait());
        assert!(
            futures_util::poll!(heard.as_mut()).is_pending(),
            "row {row}: the emitter answers its own share and no other consumer's"
        );
        other_consumer.ack_success();
        assert_eq!(
            timeout(OBSERVATION, heard)
                .await
                .assured("a row whose every consumer answered resolves at once"),
            AckOutcome::Ack,
            "row {row}: the source hears the row done"
        );
    }
}

/// The task of the emitter `statement` creates, dropped while one of its own programs waits for a
/// data-path permit with the batch `orders` in hand.
fn assert_a_waiting_program_releases_its_batch(statement: &'static str) {
    on_a_node_worker_stack(async move {
        let mut setup = EmitterSetup::new(statement);
        setup.vm = offloaded_vm_settings();
        let emitter = setup.start().await;
        let executor = emitter.executor.clone();
        // The node outlives the emitter it drops, and so does the channel its events arrive on.
        let runtime = emitter.runtime.clone();
        let filled =
            FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
        let rows = emitter.deliver(&[PLAIN, PLAIN, PLAIN]).await;
        emitter.wait_until_a_program_waits().await;
        // What the task reported while it started says nothing about the drop.
        let mut events = runtime.subscribe_events();

        let released = emitter.drop_it().await;

        assert_eq!(
            released,
            undelivered(3),
            "the drop counts every record of the waiting batch once, while the permit stays held"
        );
        assert_each_row_released_once(rows).await;
        assert_no_runtime_events(&mut events).await;
        filled.release().await;
        assert_eq!(
            executor.snapshot().data_path.waiting,
            0,
            "the dropped program gave up its place in line"
        );
    });
}

/// The task of the emitter `statement` creates, dropped while one of its error arms waits for a
/// data-path permit to decide about the first row its program failed.
fn assert_a_waiting_arm_releases_its_batch(statement: &'static str) {
    on_a_node_worker_stack(async move {
        let mut setup = EmitterSetup::new(statement);
        setup.arms_vm = offloaded_vm_settings();
        let emitter = setup.start().await;
        let executor = emitter.executor.clone();
        // The node outlives the emitter it drops, and so does the channel its events arrive on.
        let runtime = emitter.runtime.clone();
        let filled =
            FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
        let rows = emitter
            .deliver(&[INDIVISIBLE, PLAIN, INDIVISIBLE, PLAIN])
            .await;
        emitter.wait_until_a_program_waits().await;
        let mut events = runtime.subscribe_events();

        let released = emitter.drop_it().await;

        assert_eq!(
            released,
            undelivered(4),
            "the drop counts the row the arm waits for, the failed row behind it and the rows the \
             program kept, each once"
        );
        assert_each_row_released_once(rows).await;
        assert_no_runtime_events(&mut events).await;
        filled.release().await;
    });
}

/// A drop of an emitter whose batch waits under `REQUIRED WAIT` for state that never arrives is
/// answered at once: the batch's records are counted as undelivered and their sources hear them
/// done, as they do for records the emitter had buffered.
#[test]
fn a_drop_releases_the_batch_held_for_required_state() {
    on_a_node_worker_stack(async move {
        let emitter = EmitterSetup::new(
            "CREATE HTTP REQUEST EMITTER published FROM orders USING MATERIALIZED STATE settings \
             REQUIRED WAIT TO api METHOD 'POST' PATH '/orders' ON RESPONSE 2xx OK ON RESPONSE ANY \
             RETRY MODE ACK RETRY POLICY BACKOFF 10m MAX 10m WITHOUT BODY FLUSH IMMEDIATE;",
        )
        .start()
        .await;
        let counters = emitter.counters.clone();
        let rows = emitter.deliver(&[PLAIN, PLAIN, PLAIN]).await;
        emitter
            .wait_until("the batch parks on its required state", |emitter| {
                emitter.counters.parked_work() != 0
            })
            .await;

        let released = emitter.drop_it().await;

        assert_eq!(
            released,
            undelivered(3),
            "the drop counts every record of the batch that waits for its state"
        );
        assert_each_row_released_once(rows).await;
        assert_eq!(
            counters.parked_work(),
            0,
            "the dropped batch no longer waits for the state"
        );
    });
}

#[test]
fn a_drop_releases_the_batch_whose_source_filter_waits_for_a_permit() {
    assert_a_waiting_program_releases_its_batch(
        "CREATE HTTP REQUEST EMITTER published FROM orders WHERE input.amount > 0 TO api METHOD \
         'POST' PATH '/orders' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY MODE ACK RETRY POLICY \
         BACKOFF 10m MAX 10m WITHOUT BODY FLUSH IMMEDIATE;",
    );
}

#[test]
fn a_drop_releases_the_batch_whose_route_waits_for_a_permit() {
    assert_a_waiting_program_releases_its_batch(
        "CREATE HTTP REQUEST EMITTER published FROM orders TO api METHOD 'POST' PATH '/orders' ON \
         RESPONSE 2xx OK ON RESPONSE ANY RETRY MODE ACK RETRY POLICY BACKOFF 10m MAX 10m ENCODE \
         USING order_codec INHERIT ALL SET amount = input.amount * 2 FLUSH IMMEDIATE;",
    );
}

#[test]
fn a_drop_releases_the_batch_whose_ordering_group_waits_for_a_permit() {
    assert_a_waiting_program_releases_its_batch(
        "CREATE SQS QUEUE EMITTER published FROM orders TO queues QUEUE 'orders.fifo' FIFO GROUP \
         input.tenant SEND SINGLE MODE ACK RETRY POLICY BACKOFF 10m MAX 10m ENCODE USING \
         order_codec FLUSH IMMEDIATE;",
    );
}

#[test]
fn a_drop_releases_the_batch_whose_envelope_waits_for_a_permit() {
    assert_a_waiting_program_releases_its_batch(
        "CREATE RABBITMQ EXCHANGE EMITTER published FROM orders TO exchanges EXCHANGE \
         'orders_out' ROUTING KEY input.tenant MODE NO ACK RETRY POLICY BACKOFF 10m MAX 10m ON \
         LOST IN FLIGHT RESEND ENCODE USING order_codec FLUSH IMMEDIATE;",
    );
}

#[test]
fn a_drop_releases_the_rows_a_source_filter_failed_and_the_rows_it_kept() {
    assert_a_waiting_arm_releases_its_batch(
        "CREATE HTTP REQUEST EMITTER published FROM orders WHERE input.amount / input.divisor > 0 \
         TO api METHOD 'POST' PATH '/orders' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY MODE ACK \
         RETRY POLICY BACKOFF 10m MAX 10m WITHOUT BODY FLUSH IMMEDIATE ON EVALUATION ERROR WHERE \
         input.divisor = 0 LOG;",
    );
}

#[test]
fn a_drop_releases_the_rows_a_route_failed_and_the_rows_it_built() {
    assert_a_waiting_arm_releases_its_batch(
        "CREATE HTTP REQUEST EMITTER published FROM orders TO api METHOD 'POST' PATH '/orders' ON \
         RESPONSE 2xx OK ON RESPONSE ANY RETRY MODE ACK RETRY POLICY BACKOFF 10m MAX 10m ENCODE \
         USING order_codec INHERIT ALL SET amount = input.amount / input.divisor FLUSH IMMEDIATE \
         ON EVALUATION ERROR WHERE input.divisor = 0 LOG;",
    );
}

/// An emitter that gives its records up hands each to its error arms. A drop that arrives while an
/// arm waits for the first of them releases that record and the ones behind it, which the buffer
/// no longer holds.
#[test]
fn a_drop_releases_the_given_up_records_an_error_arm_waits_for() {
    on_a_node_worker_stack(async move {
        let mut setup = EmitterSetup::new(
            "CREATE HTTP REQUEST EMITTER published FROM orders TO api METHOD 'POST' PATH \
             '/orders' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY MODE ACK RETRY POLICY BACKOFF 10m \
             MAX 10m GIVE UP AFTER 0s WITHOUT BODY FLUSH IMMEDIATE ON UNAVAILABLE ERROR WHERE \
             input.amount > 0 LOG;",
        );
        setup.arms_vm = offloaded_vm_settings();
        let emitter = setup.start().await;
        let executor = emitter.executor.clone();
        let filled =
            FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
        let rows = emitter.deliver(&[PLAIN, PLAIN, PLAIN]).await;
        emitter.wait_until_a_program_waits().await;

        let released = emitter.drop_it().await;

        assert_eq!(
            released,
            undelivered(3),
            "the drop counts the record the arm waits for and the two behind it, each once"
        );
        assert_each_row_released_once(rows).await;
        filled.release().await;
    });
}

/// The task of the client emitter `statement` creates, which nobody reads, dropped while a publish
/// of the batch `orders` waits for a consumer to take it, once `start` began that publish.
///
/// The drop ends the publish, and the drain or flush that waits for it, and releases the batch's
/// records like every other, and the publish gives back what it held for the payload. The drop then
/// closes the emitter's open client without a finish, which is how a dropped emitter ends, not a
/// failure the node reports. A stop whose drain the drop ended never hears that it finished.
fn assert_a_waiting_publish_releases_its_batch(statement: &'static str, start: PublishStart) {
    on_a_node_worker_stack(async move {
        let emitter = EmitterSetup::new(statement).start().await;
        let executor = emitter.executor.clone();
        // The node outlives the emitter it drops, and so does the channel its events arrive on.
        let runtime = emitter.runtime.clone();
        let rows = emitter.deliver(&[PLAIN, PLAIN, PLAIN]).await;
        emitter.wait_until_it_holds(3).await;
        let stop = emitter.start_publishing(start).await;
        // A client delivery takes the payload's memory as its publish begins and keeps it until a
        // consumer answers, and nothing else of the emitter takes memory of that class.
        emitter
            .wait_until(
                "a publish holds the batch's payload for a consumer",
                |emitter| emitter.executor.snapshot().bulk_memory.reserved_bytes > 0,
            )
            .await;
        let mut events = runtime.subscribe_events();

        let released = emitter.drop_it().await;

        assert_eq!(
            released,
            undelivered(3),
            "the drop counts the records whose publish it ended"
        );
        assert_each_row_released_once(rows).await;
        assert_no_runtime_events(&mut events).await;
        if let Some(stop) = stop {
            assert!(
                !matches!(stop.await, Ok(Ok(()))),
                "the stop never hears that the drain the drop ended finished"
            );
        }
        let returned = async {
            while executor.snapshot().bulk_memory.reserved_bytes > 0 {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::task::yield_now().await;
            }
        };
        assert!(
            timeout(OBSERVATION, returned).await.is_ok(),
            "the ended publish gives back the memory its payload held"
        );
    });
}

/// A batch whose size reaches its flush boundary as the buffer takes it starts its publish at once.
/// A drop ends that publish while it waits for a consumer.
#[test]
fn a_drop_ends_a_publish_that_waits_for_a_consumer_and_closes_the_open_client() {
    assert_a_waiting_publish_releases_its_batch(
        "CREATE CLIENT CONSUMER EMITTER published FROM orders TO SCHEMA order MODE ACK SEQUENTIAL \
         ACK TIMEOUT 10m RETRY POLICY BACKOFF 10m MAX 10m INHERIT ALL BATCH MAX MESSAGES 16 MAX \
         SIZE 1MiB FLUSH EACH 10m MAX BATCH SIZE 1B;",
        PublishStart::Buffer,
    );
}

/// Under `FLUSH IMMEDIATE` the buffer holds a batch until its short flush deadline, and the flush
/// that deadline starts publishes it. A drop ends that flush while it waits for a consumer.
#[test]
fn a_drop_ends_a_timed_flush_that_waits_for_a_consumer() {
    assert_a_waiting_publish_releases_its_batch(
        "CREATE CLIENT CONSUMER EMITTER published FROM orders TO SCHEMA order MODE ACK SEQUENTIAL \
         ACK TIMEOUT 10m RETRY POLICY BACKOFF 10m MAX 10m INHERIT ALL BATCH MAX MESSAGES 16 MAX \
         SIZE 1MiB FLUSH IMMEDIATE;",
        PublishStart::Buffer,
    );
}

/// A stop drains what the emitter holds before it finishes the emitter's client. A drop ends that
/// drain while its publish waits for a consumer.
#[test]
fn a_drop_ends_a_stops_drain_that_waits_for_a_consumer() {
    assert_a_waiting_publish_releases_its_batch(
        A_CLIENT_THAT_HOLDS_ITS_BATCHES,
        PublishStart::Stop,
    );
}

/// A flush command, which a drain or an alteration of the domain asks for, publishes what the
/// emitter holds whatever its cadence. A drop ends it while its publish waits for a consumer.
#[test]
fn a_drop_ends_a_flush_command_that_waits_for_a_consumer() {
    assert_a_waiting_publish_releases_its_batch(
        A_CLIENT_THAT_HOLDS_ITS_BATCHES,
        PublishStart::FlushCommand,
    );
}

/// Once the relay an emitter reads ends, the emitter flushes everything it holds. A drop ends that
/// flush while its publish waits for a consumer.
#[test]
fn a_drop_ends_the_flush_after_its_relay_ended_that_waits_for_a_consumer() {
    assert_a_waiting_publish_releases_its_batch(
        A_CLIENT_THAT_HOLDS_ITS_BATCHES,
        PublishStart::EndedRelay,
    );
}

/// An emitter whose connector could not use its destination opens it again once its retry is due.
/// A drop that arrives while that reopen waits for a place under its client's `MAX REQUESTS` ends
/// the reopen and releases the batch the emitter holds until the connector opens. The reopen the
/// drop ended is no failed reconnect: the emitter counts no failed attempt and publishes no retry,
/// and still shows the failure it reconnected after.
///
/// The emitter's first look-up of its table finds no such host, so the batch it takes waits in its
/// buffer for the connector. The test then holds the client's only place on the node, so the next
/// reopen waits for that place before it asks anything of the network.
#[test]
fn a_drop_ends_a_reopen_that_waits_for_a_place_of_its_client() {
    on_a_node_worker_stack(async move {
        let emitter = EmitterSetup::new(
            "CREATE CLICKHOUSE TABLE EMITTER published FROM orders TO warehouse TABLE 'orders' \
             MODE ACK RETRY POLICY BACKOFF 10ms MAX 10ms ON LOST IN FLIGHT RESEND VALUES { \
             \"amount\" = input.amount } BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;",
        )
        .resolving()
        .await
        .start()
        .await;
        // The node outlives the emitter it drops, and so do its client's places and its events.
        let runtime = emitter.runtime.clone();
        let domain = emitter.domain.clone();
        let warehouse = named::<ClientName>("warehouse");
        let rows = emitter.deliver(&[PLAIN, PLAIN, PLAIN]).await;
        // The task takes input only once the first open of its connector, the first look-up
        // included, has ended.
        emitter.wait_until_it_holds(3).await;
        let LeasedPooledClient {
            pooled: places,
            interest: _interest,
        } = runtime
            .lease_request_places(&domain, &warehouse, NonZeroU32::MIN)
            .await
            .assured("the client's places are the ones the emitter leased");
        let place = places.acquire().await;
        emitter
            .wait_until("a reopen waits for the client's only place", |emitter| {
                matches!(
                    emitter.runtime.client_request_places(&domain, &warehouse),
                    Some(used) if used.waiting == 1
                )
            })
            .await;
        // The status outlives the emitter's task, which takes it off the node as it ends.
        let status = emitter.status();
        let shown = status.snapshot();
        let mut events = runtime.subscribe_events();

        let released = emitter.drop_it().await;

        assert_eq!(
            released,
            undelivered(3),
            "the drop counts every record the emitter held for its connector, once"
        );
        assert_each_row_released_once(rows).await;
        assert_no_runtime_events(&mut events).await;
        assert_eq!(
            status.snapshot(),
            shown,
            "the drop publishes no retry: the emitter still shows the failure it reconnected after"
        );
        assert_eq!(
            places.used().waiting,
            0,
            "the ended reopen gave up its place in line"
        );
        drop(place);
    });
}

/// An emitter that gives two batches up at once hands each to its error arms in turn. A drop that
/// ends the arm waiting for the first record of the first batch releases that record, the records
/// behind it and the whole second batch, which no arm has seen yet.
///
/// Both batches wait in the buffer for a flush cadence the test never reaches, until a flush command
/// publishes them. The publish finds no such host, and that one failed attempt starts the
/// `GIVE UP AFTER 0s` of both, so the emitter gives both up together.
#[test]
fn a_drop_releases_a_second_given_up_batch_once_it_ended_the_arm_of_the_first() {
    on_a_node_worker_stack(async move {
        let mut setup = EmitterSetup::new(
            "CREATE HTTP REQUEST EMITTER published FROM orders TO api METHOD 'POST' PATH \
             '/orders' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY MODE ACK RETRY POLICY BACKOFF 10m \
             MAX 10m GIVE UP AFTER 0s WITHOUT BODY FLUSH EACH 10m MAX BATCH SIZE 1MiB ON \
             UNAVAILABLE ERROR WHERE input.amount > 0 LOG;",
        )
        .resolving()
        .await;
        setup.arms_vm = offloaded_vm_settings();
        let emitter = setup.start().await;
        let executor = emitter.executor.clone();
        // The node outlives the emitter it drops, and so does the channel its events arrive on.
        let runtime = emitter.runtime.clone();
        let filled =
            FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
        let mut rows = emitter.deliver(&[PLAIN, PLAIN, PLAIN]).await;
        emitter.wait_until_it_holds(3).await;
        rows.extend(emitter.deliver(&[PLAIN, PLAIN]).await);
        emitter.wait_until_it_holds(5).await;
        emitter.request_a_flush_command();
        emitter.wait_until_a_program_waits().await;
        let mut events = runtime.subscribe_events();

        let released = emitter.drop_it().await;

        assert_eq!(
            released,
            undelivered(5),
            "the drop counts the record the arm waits for, the two behind it and the two records \
             of the second batch, each once"
        );
        assert_each_row_released_once(rows).await;
        assert_no_runtime_events(&mut events).await;
        filled.release().await;
    });
}

/// How many records the batch of `a_drop_between_two_given_up_records_logs_none_behind_it` carries:
/// more than its error arm logs before the emitter's task lets the node's other tasks run.
const LONG_BATCH: usize = 128;

/// An emitter whose error arm only logs hands the records of a batch it gave up to that arm one by
/// one, and every so often lets the node's other tasks run between two of them. A drop that arrives
/// then reaches no record behind it: none of them is logged, the emitter reports no failure, and
/// each is released as done and counted.
///
/// The batch waits in the buffer for a flush cadence the test never reaches, until a flush command
/// publishes it. The publish finds no such host, and `GIVE UP AFTER 0s` gives the batch up at once.
/// The test hears the arm log its first record and runs again only once the task lets other tasks
/// run, so its drop arrives between two records.
#[test]
fn a_drop_between_two_given_up_records_logs_none_behind_it() {
    on_a_node_worker_stack(async move {
        let emitter = EmitterSetup::new(
            "CREATE HTTP REQUEST EMITTER published FROM orders TO api METHOD 'POST' PATH \
             '/orders' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY MODE ACK RETRY POLICY BACKOFF 10m \
             MAX 10m GIVE UP AFTER 0s WITHOUT BODY FLUSH EACH 10m MAX BATCH SIZE 1MiB ON \
             UNAVAILABLE ERROR LOG;",
        )
        .resolving()
        .await
        .start()
        .await;
        // The node outlives the emitter it drops, and so does the channel its events arrive on.
        let runtime = emitter.runtime.clone();
        let mut events = runtime.subscribe_events();
        let rows = emitter.deliver(&[PLAIN; LONG_BATCH]).await;
        emitter.wait_until_it_holds(LONG_BATCH).await;
        emitter.request_a_flush_command();
        assert!(
            timeout(OBSERVATION, next_logged_record(&mut events))
                .await
                .is_ok(),
            "the arm logs the first record it is handed"
        );

        let released = emitter.drop_it().await;

        let logged = logged_records(&mut events)
            .await
            .checked_add(1)
            .assured("one batch logs fewer records than usize::MAX");
        assert!(
            logged < LONG_BATCH,
            "the drop arrives between two records, and no record behind it reaches the arm: \
             {logged} of {LONG_BATCH} logged"
        );
        let behind = u64::try_from(
            LONG_BATCH
                .checked_sub(logged)
                .assured("the arm logs only records of the batch"),
        )
        .assured("one batch holds fewer records than u64::MAX");
        assert_eq!(
            released,
            undelivered(behind),
            "the drop counts every record the arm did not log, once"
        );
        assert_each_row_released_once(rows).await;
    });
}

/// Waits for the first event the node raises, which reports the error of a record, as an error
/// arm's `LOG` raises it.
async fn next_logged_record(events: &mut broadcast::Receiver<RuntimeEvent>) {
    let event = events
        .recv()
        .await
        .assured("the test reads every event the node raises");
    assert!(
        is_logged_record(&event),
        "the node raises nothing before the arm logs its first record: {event:?}"
    );
}

/// Counts the events the node raised since `events` was last read, without waiting for more. Each
/// reports the error of a record, as an error arm's `LOG` raises it: the emitter reports no failure
/// of its own. The cooperative budget would read the channel as empty once the test spent it, so
/// each read is made outside it.
async fn logged_records(events: &mut broadcast::Receiver<RuntimeEvent>) -> usize {
    let mut logged = 0_usize;
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut received = std::pin::pin!(nervix_primitives::task::unconstrained(events.recv()));
        match futures_util::poll!(received.as_mut()) {
            std::task::Poll::Pending => return logged,
            std::task::Poll::Ready(event) => {
                let event = event.assured("the test reads every event the node raises");
                assert!(
                    is_logged_record(&event),
                    "the node raises only the records the arm logs: {event:?}"
                );
                logged = logged
                    .checked_add(1)
                    .assured("one batch logs fewer records than usize::MAX");
            }
        }
    }
}

/// Whether `event` reports the error of a record, which an error arm's `LOG` raises, rather than a
/// failure that is no classified error, such as the connector's.
fn is_logged_record(event: &RuntimeEvent) -> bool {
    matches!(
        event,
        RuntimeEvent::Error(RuntimeErrorEvent { error: Some(_), .. })
    )
}

/// The buffer takes a batch as its publish is called. So a drop that was requested before the
/// publish began, which then never begins, finds the batch in the buffer.
#[nervix_primitives::test]
async fn a_publish_that_never_begins_leaves_its_batch_in_the_buffer() {
    let context = emitter_context();
    let fault_injection = ConfiguredFaultInjection::default();
    let mut backoff = RuntimeReconnectBackoff::default();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let (_stop_tx, mut stop_rx) = watch::channel(None);
    let mut give_up = EmitterGiveUp::new(None);
    let mut control = EmitterPublishControl {
        fault_injection: &fault_injection,
        shutdown_rx: &mut shutdown_rx,
        stop_rx: &mut stop_rx,
        backoff: &mut backoff,
        give_up: &mut give_up,
    };
    let mut connector = EmitterConnectorState::Unavailable {
        external_code: None,
        retry_open: None,
        reason: "the test opens no connector".to_string(),
    };
    let mut buffer = EmitterBatchBuffer::default();
    buffer.set_flush_policy(RuntimeFlushPolicy::Immediate {
        minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    });
    let (acks, completion) = AckSet::root();
    let batch = EmitterPublishBatch::from_batch(
        input_batch_with(1, 0, acks),
        Timestamp::from_unix_nanos(1),
    );
    let requested = CancellationToken::new();
    requested.cancel();
    let node_drop = NodeDrop::new(requested, DiscardedWorkKind::UndeliveredRecords);

    let published = {
        let publish =
            std::pin::pin!(connector.publish_batch(&context, &mut control, &mut buffer, batch));
        node_drop.cut(publish).await
    };

    assert!(published.is_none(), "a requested drop begins no publish");
    assert_eq!(buffer.release_as_done(), 1, "the buffer holds the record");
    assert_eq!(completion.wait().await, AckOutcome::Ack);
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use nervix_model_harness::shuttle::check_random_and_pct;

    use super::*;
    use crate::runtime::test_fixtures::let_the_raced_work_go_on;

    /// The production task of a client emitter nobody reads, and a batch whose source filter and
    /// route wait behind a full data path, while the emitter's drop and the release of the data path
    /// race the batch from its filter's wait through the route into the emitter's buffer and the
    /// publish that waits for a consumer. The batch reaches its flush boundary as the buffer takes
    /// it, so its publish begins at once: a model's timer never fires, and a flush deadline would
    /// keep the batch in the buffer.
    ///
    /// Whatever the order, the drop finds each record in exactly one place: in hand where a program
    /// waits, or in the buffer, which keeps a batch while its publish waits. So it counts each
    /// record once, the emitter answers its share of each once and as done, and no program is left
    /// waiting for a permit.
    ///
    /// A client emitter opens without a network, so no client that cannot open takes part in the
    /// race.
    #[test]
    fn shuttle_a_drop_racing_a_batch_the_emitter_prepares_accounts_for_each_record_once() {
        // The task's fair `select!` polling requests modeled random data, which a depth-first
        // search refuses, so random and PCT schedules explore the race.
        check_random_and_pct(a_drop_racing_a_batch_the_emitter_prepares);
    }

    fn a_drop_racing_a_batch_the_emitter_prepares() {
        shuttle::future::block_on(async {
            let mut setup = EmitterSetup::new(
                "CREATE CLIENT CONSUMER EMITTER published FROM orders WHERE input.amount > 0 TO \
                 SCHEMA order MODE ACK SEQUENTIAL ACK TIMEOUT 10m RETRY POLICY BACKOFF 10m MAX \
                 10m INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH EACH 10m MAX BATCH \
                 SIZE 1B;",
            );
            setup.vm = offloaded_vm_settings();
            let executor = setup.executor.clone();
            let filled =
                FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
            let emitter = setup.start().await;
            let rows = emitter.deliver(&[PLAIN, PLAIN]).await;
            // The race starts with the batch in hand: a drop takes far fewer turns than a task that
            // starts and takes its batch, so one racing that too would find nothing in hand.
            emitter.wait_until_a_program_waits().await;
            let RunningEmitter {
                runtime,
                orders: _orders,
                task,
                shutdown: _shutdown,
                ..
            } = emitter;
            let wait = runtime.graceful_task_stop();
            let dropping = nervix_primitives::task::spawn(async move {
                let_the_raced_work_go_on().await;
                task.discard(wait).await
            });
            let releasing = nervix_primitives::task::spawn(filled.release());

            let released = dropping
                .await
                .assured("the drop's requester ends")
                .assured("the dropped task answers before it ends");
            releasing.await.assured("the held permits are released");

            assert_eq!(
                released,
                undelivered(2),
                "the drop finds each record in exactly one place"
            );
            for delivered in rows {
                let DeliveredRow {
                    completion,
                    other_consumer,
                } = delivered;
                let mut heard = std::pin::pin!(completion.wait());
                assert!(
                    futures_util::poll!(heard.as_mut()).is_pending(),
                    "the emitter answers no other consumer's share"
                );
                other_consumer.ack_success();
                assert_eq!(
                    heard.await,
                    AckOutcome::Ack,
                    "the source hears the record done"
                );
            }
            assert_eq!(executor.snapshot().data_path.waiting, 0);
        });
    }
}
