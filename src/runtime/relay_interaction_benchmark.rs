//! Opaque drivers for measuring relay-interaction scheduling, and the delivery a node input
//! records for each batch it accepts, in isolation.
//!
//! This module only exists with the `benchmarks` feature. Its public surface deliberately exposes
//! benchmark operations and observations instead of Nervix runtime carriers or channels.

use std::{num::NonZeroUsize, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckMode, BranchKeyFingerprint, ClusterNodeName, DomainClockAuthority, DomainConfig, DomainName,
    DomainPace, DomainStartPoint, DomainState, DomainStatus, FieldName, ModelKind, ModelName,
    NodeRef, ParametrizerName, ParseAsType, RelayName, SchemaDefinition, SchemaName, Timestamp,
    Unit,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, mpsc, watch},
    unmodeled::sync::OnceLock,
};

use super::{
    BranchKey, BranchesOwner, ConcreteRelayRuntime, ConcreteRelayRuntimeBuild,
    DomainClockLifecycle, NodeQuiesceCounters, ReadersOnlyRelay, RelayBoundaryFanout,
    RelayBoundaryServices, RelayMessage, RelayPartitioning, RelayRecordBatch, RelayRuntimeFanIn,
    RelayUnitOwner, RemoteRuntimeConsumers, Runtime, RuntimeInputCollectPolicy, RuntimeWake,
    force_flush::DomainForceFlush,
    relay_interaction::{
        RELAY_INTERACTION_COMMAND_CAPACITY, RelayInteraction, RelayInteractionCommand,
        RelayInteractionEvent, RelayInteractionInput,
    },
};
use crate::{
    metrics::{NodeInputMetricsHandle, RuntimeMetrics},
    runtime_ack::{AckRootTracker, AckSet},
    runtime_schema::{
        CompiledSchema, RuntimeRecordMetadata, RuntimeRow, RuntimeValue, compile_schema,
    },
};

/// The externally observable result of one benchmark driver step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayInteractionBenchmarkEvent {
    Batch { rows: u64 },
    ForceFlush,
    Wake,
    Command,
    Stopped,
}

enum BenchmarkCommand {
    Drain,
}

impl RelayInteractionCommand for BenchmarkCommand {
    fn drain_inputs_before_handling(&self) -> bool {
        true
    }

    fn cancels_external_waits_while_draining(&self) -> bool {
        true
    }
}

/// An opaque, feature-gated relay interaction prepared for Criterion measurements.
pub struct RelayInteractionBenchmark {
    interaction: RelayInteraction<BenchmarkCommand>,
    sources: Vec<ReadersOnlyRelay>,
    shutdown_tx: watch::Sender<bool>,
    commands: mpsc::Sender<BenchmarkCommand>,
    force_flush: Arc<DomainForceFlush>,
    quiesce_counters: Arc<NodeQuiesceCounters>,
    batch: RelayRecordBatch,
}

impl RelayInteractionBenchmark {
    /// Creates pass-through sources whose batches are yielded without collection.
    pub fn pass_through(source_count: usize, capacity_per_source: usize) -> Self {
        Self::new(source_count, capacity_per_source, None)
    }

    /// Creates collecting sources with a deliberately distant deadline.
    ///
    /// Calling [`Self::force_flush`] drains a snapshot of all ready input, concatenates each
    /// source's unparametrized batches, then yields the force-flush event.
    pub fn collecting(source_count: usize, capacity_per_source: usize) -> Self {
        Self::new(
            source_count,
            capacity_per_source,
            Some(RuntimeInputCollectPolicy {
                interval: std::time::Duration::from_secs(3_600),
                max_batch_size: None,
            }),
        )
    }

    fn new(
        source_count: usize,
        capacity_per_source: usize,
        collect_policy: Option<RuntimeInputCollectPolicy>,
    ) -> Self {
        assert!(source_count > 0, "benchmark requires at least one source");
        let capacity = NonZeroUsize::new(capacity_per_source).assured(
            "the benchmark entry points are only reached with a nonzero constant capacity",
        );
        let mut inputs = Vec::with_capacity(source_count);
        let mut sources = Vec::with_capacity(source_count);
        let domain = DomainName::parse("relay_interaction_benchmark")
            .assured("the fixed benchmark domain satisfies the identifier grammar");
        let lifecycle = DomainClockLifecycle::new(domain.clone());
        lifecycle.synchronize(
            &DomainState {
                labels: nervix_models::EntityLabels::default(),
                id: domain,
                config: DomainConfig {
                    pace: DomainPace::Unpaced,
                },
                status: DomainStatus::Running,
                start_version: 0,
                last_start: DomainStartPoint::Resume,
                clock: None,
                stop: None,
            },
            &DomainClockAuthority::initial(),
        );
        let domain_clock = lifecycle
            .bind()
            .assured("the benchmark installs its unpaced domain clock above");
        for source in 0..source_count {
            let relay = RelayName::parse(&format!("benchmark_source_{source}")).assured(
                "the name is built here from fixed text that satisfies the identifier grammar",
            );
            let broadcast = ReadersOnlyRelay::with_capacity(capacity);
            let receiver = broadcast.new_reader();
            let input = match collect_policy {
                Some(policy) => RelayInteractionInput::collecting(
                    relay,
                    receiver,
                    policy,
                    domain_clock.clone(),
                    nervix_execution::HeldMemory::new()
                        .line(nervix_models::HeldMemoryHolder::Buffers),
                ),
                None => RelayInteractionInput::immediate(relay, receiver),
            };
            inputs.push(input);
            sources.push(broadcast);
        }
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        // Sized as the owner tasks size theirs, so the measured interaction queues as they do.
        let (commands, command_rx) = mpsc::channel(RELAY_INTERACTION_COMMAND_CAPACITY);
        let force_flush = DomainForceFlush::new();
        let quiesce_counters = Arc::new(NodeQuiesceCounters::default());
        let participant = DomainForceFlush::subscribe(&force_flush, Some(quiesce_counters.clone()));
        let interaction = RelayInteraction::with_commands(
            inputs,
            shutdown_rx,
            Some(participant),
            Some(quiesce_counters.clone()),
            command_rx,
        )
        .assured("the input list is built here with at least one source");
        Self {
            interaction,
            sources,
            shutdown_tx,
            commands,
            force_flush,
            quiesce_counters,
            batch: benchmark_batch(),
        }
    }

    /// Queues one batch on a source before the interaction is advanced.
    pub async fn enqueue(&self, source: usize) {
        self.sources[source].publish(self.batch.clone()).await;
    }

    /// Latches a force-flush request. The following steps first drain already-ready input.
    pub fn force_flush(&self) {
        self.force_flush.request();
    }

    /// Requests a drain-first command through the same bounded command channel as runtime nodes.
    pub async fn graceful_command(&self) {
        self.commands
            .send(BenchmarkCommand::Drain)
            .await
            .verified("the benchmark owns both ends of this channel for its whole lifetime");
    }

    /// Requests receiver-local watch shutdown.
    pub fn shutdown(&self) {
        self.shutdown_tx.send_replace(true);
    }

    /// Clears the synthetic shutdown signal so lifecycle overhead can be sampled repeatedly.
    pub fn clear_shutdown(&self) {
        self.shutdown_tx.send_replace(false);
    }

    /// Advances directly to a due wake event.
    pub async fn wake_now(&mut self) -> RelayInteractionBenchmarkEvent {
        let wake = RuntimeWake::after(Duration::ZERO)
            .verified("a zero timeout is always inside the monotonic clock range");
        self.next_at(wake).await
    }

    /// Returns all atomically tracked work owned by the isolated scheduler.
    pub fn quiesce_work(&self) -> usize {
        self.quiesce_counters.outstanding_work()
    }

    /// Advances the shared scheduler by one event without exposing runtime carrier types.
    pub async fn next(&mut self) -> RelayInteractionBenchmarkEvent {
        self.next_at(RuntimeWake::never()).await
    }

    async fn next_at(&mut self, wake: RuntimeWake) -> RelayInteractionBenchmarkEvent {
        let (event, _work) = self
            .interaction
            .next(wake)
            .await
            .verified(
                "the benchmark keeps its sources and command channel alive, so the interaction \
                 never ends",
            )
            .into_parts();
        match event {
            RelayInteractionEvent::Batch { batch, .. } => RelayInteractionBenchmarkEvent::Batch {
                rows: batch.message_count(),
            },
            RelayInteractionEvent::ForceFlush(completion) => {
                assert!(completion.complete());
                RelayInteractionBenchmarkEvent::ForceFlush
            }
            RelayInteractionEvent::Wake => RelayInteractionBenchmarkEvent::Wake,
            RelayInteractionEvent::Stopped(_) => RelayInteractionBenchmarkEvent::Stopped,
            RelayInteractionEvent::Command(BenchmarkCommand::Drain) => {
                RelayInteractionBenchmarkEvent::Command
            }
        }
    }
}

fn benchmark_schema() -> Arc<CompiledSchema> {
    static SCHEMA: OnceLock<Arc<CompiledSchema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(compile_schema(
                SchemaDefinition {
                    name: SchemaName::parse("relay_interaction_benchmark").assured(
                        "the name is built here from fixed text that satisfies the identifier \
                         grammar",
                    ),
                    fields: vec![nervix_models::SchemaField {
                        name: FieldName::parse("value").assured(
                            "the name is built here from fixed text that satisfies the identifier \
                             grammar",
                        ),
                        ty: ParseAsType::I64,
                        optional: false,
                        sensitive: false,
                    }],
                }
                .as_ref(),
            ))
        })
        .clone()
}

fn benchmark_batch() -> RelayRecordBatch {
    let watermark = Timestamp::from_unix_nanos(1);
    let schema = benchmark_schema();
    let mut builder = schema.batch_builder(1);
    builder
        .append(Some(&RuntimeValue::I64(1)))
        .assured("the single I64 value is built here against the schema declared beside it");
    builder
        .finish_row()
        .assured("the single I64 value is built here against the schema declared beside it");
    let batch = builder
        .finish()
        .assured("the single I64 value is built here against the schema declared beside it");
    let record = batch
        .runtime_row(
            0,
            RuntimeRecordMetadata::from_ingested_at_watermarks(watermark, watermark),
        )
        .assured("the single I64 value is built here against the schema declared beside it");
    RelayRecordBatch::single(schema, None, record, AckSet::empty())
        .assured("the single I64 value is built here against the schema declared beside it")
}

/// A node input with branch-local series beside its global ones, and one relay batch it accepts,
/// prepared for measuring what recording that batch's delivery costs.
pub struct DeliveryObservationBenchmark {
    input: NodeInputMetricsHandle,
    batch: RelayRecordBatch,
    delivered_at: Timestamp,
}

impl DeliveryObservationBenchmark {
    /// A batch of `rows` rows ingested `spacing` apart, the newest `spacing` before delivery. A
    /// zero spacing ingests every row one millisecond before delivery, as one ingest group is.
    pub fn new(rows: usize, spacing: Duration) -> Self {
        let domain = DomainName::parse("relay_interaction_benchmark")
            .assured("the fixed benchmark domain satisfies the identifier grammar");
        let node = ModelName::parse("delivery_benchmark")
            .assured("the fixed benchmark node satisfies the identifier grammar");
        let relay = RelayName::parse("benchmark_source")
            .assured("the fixed benchmark relay satisfies the identifier grammar");
        let physical_node = ClusterNodeName::parse("node-1")
            .assured("the fixed benchmark node name satisfies the cluster name grammar");
        let input = RuntimeMetrics::default().resolve_node_input_metrics(
            &domain,
            ModelKind::Junction,
            &node,
            &relay,
            Some(&physical_node),
            Some(BranchKeyFingerprint::of_canonical_text(
                r#"{"tenant":"acme"}"#,
            )),
        );
        let delivered_at = Timestamp::from_unix_nanos(1_790_000_000_000_000_000);
        Self {
            input,
            batch: delivery_batch(rows, spacing, delivered_at),
            delivered_at,
        }
    }

    /// Records the batch's delivery once: its traffic, its latest watermark, and the delivery
    /// latency of every row.
    pub fn observe(&self) {
        self.input
            .observe_delivery(&self.batch.delivery_observation(self.delivered_at));
    }
}

fn delivery_batch(rows: usize, spacing: Duration, delivered_at: Timestamp) -> RelayRecordBatch {
    let schema = benchmark_schema();
    let mut builder = schema.batch_builder(rows);
    for row in 0..rows {
        let value = i64::try_from(row).assured("a benchmark batch holds fewer than 2^63 rows");
        builder
            .append(Some(&RuntimeValue::I64(value)))
            .assured("the I64 value is built here against the schema declared beside it");
        builder
            .finish_row()
            .assured("the I64 value is built here against the schema declared beside it");
    }
    let batch = Arc::new(
        builder
            .finish()
            .assured("the I64 values are built here against the schema declared beside them"),
    );
    let mut messages = Vec::with_capacity(rows);
    for row in 0..rows {
        let rank = u32::try_from(row + 1).assured("a benchmark batch holds fewer than 2^32 rows");
        let age = spacing
            .checked_mul(rank)
            .assured("a benchmark batch spans far less than the Duration range")
            .max(Duration::from_millis(1));
        let watermark = delivered_at
            .checked_sub(age)
            .assured("a benchmark batch is far younger than the Unix nanosecond range");
        let record = RuntimeRow::new(
            batch.clone(),
            row,
            RuntimeRecordMetadata::from_ingested_at_watermarks(watermark, watermark),
        )
        .assured("the row index is inside the batch built above");
        messages.push(RelayMessage {
            key: None,
            record,
            acks: AckSet::empty(),
        });
    }
    RelayRecordBatch::from_messages(schema, messages)
        .assured("every message shares the unparametrized key and the schema declared above")
}

/// A relay with the parts of established branches on the node that owns it, the producer of each
/// branch, and the relay's one reader, which takes the batches of every branch as an emitter does.
/// A step measures the whole way of one batch through the relay, however many branches it holds.
pub struct RelayBranchPathBenchmark {
    producers: Vec<BranchProducer>,
    reader: RelayRuntimeFanIn,
    /// While this node owns the relay's unit, the relay's metric series record each batch that the
    /// unit's parts take in.
    _owner: Option<RelayUnitOwner>,
}

/// What one branch sends: its producer's handle on the relay, and the batch it sends every time.
struct BranchProducer {
    relay: ConcreteRelayRuntime,
    batch: RelayRecordBatch,
}

impl RelayBranchPathBenchmark {
    /// A relay that holds the parts of `live` branches, each bound by its producer. Nobody owns its
    /// unit, so no metric series records what it takes in.
    pub fn new(live: usize) -> Self {
        let runtime = Runtime::new();
        let domain = DomainName::parse("relay_branches")
            .assured("the fixed benchmark domain satisfies the identifier grammar");
        let relay = RelayName::parse("orders")
            .assured("the fixed benchmark relay satisfies the identifier grammar");
        let parametrizer = ParametrizerName::parse("by_tenant")
            .assured("the fixed benchmark parametrizer satisfies the identifier grammar");
        let owner = ClusterNodeName::parse("node-1")
            .assured("the fixed benchmark node satisfies the identifier grammar");
        let mut branches = Vec::with_capacity(live);
        let mut incarnation = 0_u64;
        for index in 0..live {
            incarnation = incarnation
                .checked_add(1)
                .assured("a benchmark holds far fewer than 2^64 branches");
            branches.push((tenant_key(index), incarnation));
        }
        runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            Unit::SINGLE,
            owner,
            branches.clone(),
        );
        let fanout = RelayBoundaryFanout::parametrized(
            NonZeroUsize::MIN,
            runtime.executor().held_memory(),
            BranchesOwner::new(&runtime, &domain, &parametrizer, &relay),
        );
        let reader = fanout.register_reader(
            &NodeRef::new(
                ModelKind::Emitter,
                ModelName::parse("orders_out")
                    .assured("the fixed benchmark emitter satisfies the identifier grammar"),
            ),
            AckMode::Attached,
        );
        let services = Arc::new(RelayBoundaryServices::new(
            fanout,
            &RemoteRuntimeConsumers::default(),
            None,
            RelayPartitioning::Whole,
            Arc::new(AckRootTracker::default()),
        ));
        let mut producers = Vec::with_capacity(live);
        for (key, incarnation) in branches {
            let mut batch = benchmark_batch();
            batch.key = Some(key.clone());
            producers.push(BranchProducer {
                relay: ConcreteRelayRuntime::new(ConcreteRelayRuntimeBuild {
                    key: Some(key),
                    incarnation: Some(incarnation),
                    runtime: runtime.clone(),
                    domain: domain.clone(),
                    relay: relay.clone(),
                    services: services.clone(),
                    delivery_lifetime: CancellationToken::new(),
                }),
                batch,
            });
        }
        Self {
            producers,
            reader,
            _owner: None,
        }
    }

    /// The relay of [`Self::new`] on the node that owns its unit, as a running domain has it, so the
    /// relay's metric series record every batch it takes in.
    pub fn owned(live: usize) -> Self {
        let mut benchmark = Self::new(live);
        let relay = &benchmark
            .producers
            .first()
            .assured("every benchmark case asks for at least one branch")
            .relay;
        let owner = relay
            .runtime
            .own_relay_unit(&relay.domain, &relay.relay, Unit::SINGLE, &relay.services)
            .assured("the unpartitioned relay built above has its single unit");
        benchmark._owner = Some(owner);
        benchmark
    }

    /// Branch `index` sends one batch into the relay, and the relay's reader takes it. Returns the
    /// number of rows the reader got.
    pub async fn step(&mut self, index: usize) -> u64 {
        let producer = &mut self.producers[index];
        producer
            .relay
            .dispatch_boundary(&producer.batch, None)
            .await
            .assured("the relay's reader took every batch before this one");
        self.reader
            .recv()
            .await
            .verified("the batch above went to the relay's one reader")
            .message_count()
    }
}

fn tenant_key(index: usize) -> BranchKey {
    let field = FieldName::parse("tenant").assured("the benchmark's branch field is valid");
    BranchKey::from_fields([(field, RuntimeValue::String(format!("tenant-{index}")))])
        .assured("one string field is a valid branch key")
}
