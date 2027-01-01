//! One processor branch task of a planned processor, driven through its production owner, for
//! owner tests and for measuring what each batch costs from the relay the branch reads it from until
//! the branch has handled it. The benchmark of a whole unit plans its processor here too, and feeds
//! its unit through the same relay.
//!
//! This module only exists in tests and with the `benchmarks` feature. Its public surface exposes
//! benchmark operations instead of Nervix runtime carriers.
//!
//! Layer: harness.
//! - **Owns.** A planned junction, reorderer, correlator or deduplicator, the task that runs one
//!   of its branches, the relays that branch reads, the relays of its outputs and the tasks that
//!   drain them.
//! - **Depends on.** The production planner, branch template, branch task and relays.
//! - **Must not know.** Schedules, interconnect or control-plane placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "drives one processor branch task through its production owner"
    )
)]

use std::{collections::BTreeMap, num::NonZeroUsize, time::Duration};

use ahash::HashMap;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckMode, CorrelationTimeoutAction, CorrelationTimeoutPolicy, CorrelatorMatchPolicy,
    CreateCorrelator, CreateDeduplicator, CreateJunction, CreateReorderer, CreateSchema,
    DomainConfig, DomainName, DomainNodeRef, DomainPace, DomainStartPoint, DomainState,
    DomainStatus, ErrorArms, FlushPolicy, Model, ModelKind, ModelName, NodeParametrization,
    NodeRef, ParseAsType, ProcessorInputs, ProcessorOutput, ProcessorOutputs, RelayName,
    SchemaField, SchemaFingerprint, Unit,
};
use nervix_primitives::sync::{
    Arc, StdArc,
    atomic::{AtomicU64, Ordering},
    mpsc,
};
use nervix_recovery::Discarded as _;

use super::{
    BranchKey, BranchTemplate, DomainRoutingSnapshot, NodeQuiesceCounters, PreparedProcessorBranch,
    ProcessorBranchLifetime, ProcessorBranchTask, ProcessorRuntimeContext, RelayBoundaryFanout,
    RelayBoundaryServices, RelayPartitioning, RelayRecordBatch, RelayRuntimeFanIn,
    RemoteRuntimeConsumers, RetainedStateOpening, Runtime, RuntimeEnvironment, RuntimeSettings,
    ScheduledStateAssignment, ScheduledStateIdentity, TaskStopWait,
    branch_work::{BranchWork, ViewGeneration, WorkOrigin},
    planning,
    processor_branch_task::{ProcessorBranchStopMode, UnitRelays, stop_processor_branch_task},
    relay_branch_readers::RelayBranchReaders,
};
use crate::{
    registry::{PlannedModel, parametrized_node_specs_from_models},
    runtime_ack::{AckRootTracker, AckSet},
    runtime_schema::{CompiledSchema, RuntimeRecordBatch, RuntimeValue, compile_schema},
};

pub(in crate::runtime) fn name<T: std::str::FromStr>(text: &str) -> T
where
    T::Err: std::fmt::Debug,
{
    text.parse()
        .assured("fixture names are fixed valid identifiers")
}

/// The one schema every relay of a fixture graph carries: an identity and a value.
pub(in crate::runtime) fn event_schema() -> Arc<CompiledSchema> {
    Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: name("event"),
        fields: [("id", ParseAsType::I64), ("value", ParseAsType::I64)]
            .into_iter()
            .map(|(field, ty)| SchemaField {
                name: name(field),
                ty,
                optional: false,
                sensitive: false,
            })
            .collect(),
    }))
}

/// A batch of `schema`, the event schema, with one row for each ingestion time of `ingested`: row
/// `n` has `id` `first + n` and the value `value(n)`, and every row carries the acknowledgement
/// `acks` makes.
pub(in crate::runtime) fn event_batch(
    schema: &Arc<CompiledSchema>,
    first: i64,
    ingested: Vec<i64>,
    value: impl Fn(i64) -> i64,
    mut acks: impl FnMut() -> AckSet,
) -> RelayRecordBatch {
    let arrow_schema = schema.arrow_schema();
    let row_acks = ingested.iter().map(|_| acks()).collect::<Vec<_>>();
    let rows = (0..ingested.len())
        .map(|row| i64::try_from(row).assured("a fixture batch is small"))
        .collect::<Vec<_>>();
    let ids: arrow_array::ArrayRef = StdArc::new(arrow_array::Int64Array::from(
        rows.iter().map(|row| first + row).collect::<Vec<_>>(),
    ));
    let values: arrow_array::ArrayRef = StdArc::new(arrow_array::Int64Array::from(
        rows.iter().map(|row| value(*row)).collect::<Vec<_>>(),
    ));
    let record_batch = arrow_array::RecordBatch::try_new(arrow_schema.clone(), vec![ids, values])
        .assured("fixture columns follow the event schema");
    let batch = RuntimeRecordBatch::from_record_batch(arrow_schema, record_batch)
        .assured("fixture batches carry the exact event schema");
    RelayRecordBatch::from_runtime_batch(
        schema.clone(),
        None,
        batch,
        super::RecordMetadataColumns::from_ingestion_nanos(ingested),
        row_acks,
    )
    .assured("fixture batches carry one acknowledgement per row")
}

/// A route to `relay` that passes every row on unchanged and dispatches what it takes as `flush`
/// says.
fn inheriting_route(relay: &RelayName, flush: FixtureFlush) -> ProcessorOutput {
    let policy = match flush {
        FixtureFlush::Immediate => FlushPolicy::Immediate,
        #[cfg(test)]
        FixtureFlush::Hourly => FlushPolicy::Each {
            interval: "1h".to_owned(),
            max_batch_size: "1MiB".to_owned(),
        },
    };
    let mut route = ProcessorOutput::with_flush_policy(relay.clone(), policy);
    route.construction.inherit = Some(nervix_models::Inheritance::All);
    route
}

/// When a fixture route dispatches what it takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum FixtureFlush {
    /// At once, which also releases what a reorderer holds at once.
    Immediate,
    /// Once an hour, so a reorderer holds its rows for its `MAX TIME`.
    #[cfg(test)]
    Hourly,
}

/// What each side of a fixture correlator builds its key, of the schema `id_key`, from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum CorrelatorKeying {
    /// The row's `id`, which every row of a fixture batch holds a value of its own for.
    Id,
    /// The row's `value`, which a batch can give every row alike.
    Value,
}

impl CorrelatorKeying {
    /// The key construction of `side`.
    fn construction(self, side: &str) -> nervix_models::KeyConstruction {
        let body = match self {
            Self::Id => "INHERIT id".to_owned(),
            Self::Value => format!("SET id = {side}.value"),
        };
        let construction = nervix_plexus::parse_route_construction(&body)
            .assured("fixture key constructions are valid Plexus");
        nervix_models::KeyConstruction {
            inherit: construction.inherit,
            assignments: construction.assignments,
        }
    }
}

/// The processor a fixture plans, reading relays `incoming` (and `right` for a correlator) and
/// writing relay `outgoing`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum FixtureProcessor {
    /// Passes every row on at once.
    Junction,
    /// Orders rows by the key `value_key` inherits their `value` into, and holds them for
    /// `MAX TIME`, or until its route flushes.
    Reorderer {
        max_time: &'static str,
        flush: FixtureFlush,
    },
    /// Pairs `incoming` rows (left) with `right` rows of an equal key, earliest first, holding
    /// unmatched rows for an hour.
    Correlator(CorrelatorKeying),
    /// Passes on the first row of every `id` within `MAX TIME`.
    Deduplicator { max_time: &'static str },
}

impl FixtureProcessor {
    fn kind(self) -> ModelKind {
        match self {
            Self::Junction => ModelKind::Junction,
            Self::Reorderer { .. } => ModelKind::Reorderer,
            Self::Correlator(_) => ModelKind::Correlator,
            Self::Deduplicator { .. } => ModelKind::Deduplicator,
        }
    }

    fn model(self, processor: &ModelName, inputs: &[RelayName], output: &RelayName) -> Model {
        let routes = ProcessorOutputs::new(vec![inheriting_route(output, FixtureFlush::Immediate)]);
        match self {
            Self::Junction => Model::Junction(CreateJunction {
                labels: Default::default(),
                memory_request: None,
                name: name(processor.as_str()),
                from: ProcessorInputs::single(inputs[0].clone()),
                output_routes: routes,
                parametrized_by: NodeParametrization::unparametrized(),
                mode: AckMode::Attached,
                filter_where: None,
                error_arms: ErrorArms::NONE,
                materialized_state: Vec::new(),
            }),
            Self::Reorderer { max_time, flush } => Model::Reorderer(CreateReorderer {
                labels: Default::default(),
                memory_request: None,
                name: name(processor.as_str()),
                from: ProcessorInputs::single(inputs[0].clone()),
                output_routes: ProcessorOutputs::new(vec![inheriting_route(output, flush)]),
                parametrized_by: NodeParametrization::unparametrized(),
                order_by: nervix_models::ProcessorKey {
                    schema: name("value_key"),
                    inherit: Some(nervix_models::Inheritance::Fields(vec![
                        nervix_models::InheritedField {
                            field: name("value"),
                            leak_sensitive: false,
                        },
                    ])),
                    assignments: Vec::new(),
                },
                max_time: max_time.to_owned(),
                mode: AckMode::Attached,
                filter_where: None,
                error_arms: ErrorArms::NONE,
                materialized_state: Vec::new(),
            }),
            Self::Correlator(keying) => {
                let mut route = inheriting_route(output, FixtureFlush::Immediate);
                route.construction = nervix_plexus::parse_route_construction(
                    "SET id = left.id, value = right.value",
                )
                .assured("the fixture correlator's construction is valid Plexus");
                Model::Correlator(CreateCorrelator {
                    labels: Default::default(),
                    memory_request: None,
                    name: name(processor.as_str()),
                    left: ProcessorInputs::single(inputs[0].clone()),
                    right: ProcessorInputs::single(inputs[1].clone()),
                    output_routes: ProcessorOutputs::new(vec![route]),
                    parametrized_by: NodeParametrization::unparametrized(),
                    correlate_by: nervix_models::CorrelationKey {
                        schema: name("id_key"),
                        left: keying.construction("left"),
                        right: keying.construction("right"),
                    },
                    match_policy: CorrelatorMatchPolicy::Earliest,
                    max_time: "1h".to_owned(),
                    timeout_policy: CorrelationTimeoutPolicy {
                        left: CorrelationTimeoutAction::Drop,
                        right: CorrelationTimeoutAction::Drop,
                    },
                    mode: AckMode::Attached,
                    filter_where: None,
                    error_arms: ErrorArms::NONE,
                    materialized_state: Vec::new(),
                })
            }
            Self::Deduplicator { max_time } => Model::Deduplicator(CreateDeduplicator {
                labels: Default::default(),
                memory_request: None,
                name: name(processor.as_str()),
                from: ProcessorInputs::single(inputs[0].clone()),
                output_routes: routes,
                parametrized_by: NodeParametrization::unparametrized(),
                deduplicate_on: nervix_models::ProcessorKey {
                    schema: name("id_key"),
                    inherit: Some(nervix_models::Inheritance::Fields(vec![
                        nervix_models::InheritedField {
                            field: name("id"),
                            leak_sensitive: false,
                        },
                    ])),
                    assignments: Vec::new(),
                },
                max_time: max_time.to_owned(),
                mode: AckMode::Attached,
                filter_where: None,
                error_arms: ErrorArms::NONE,
                materialized_state: Vec::new(),
            }),
        }
    }
}

/// How a fixture's runtime runs the programs of the processor it plans. By default a program runs
/// behind the data-path semaphore only once it reads enough rows; below that it runs inline.
#[derive(Clone, Default)]
pub(in crate::runtime) struct FixtureExecution {
    pub(in crate::runtime) executor: nervix_execution::Executor,
    /// Whether every program runs behind the data-path semaphore, however few rows it reads.
    pub(in crate::runtime) behind_data_path: bool,
}

/// Has `runtime` run one unpaced domain, and names it.
pub(in crate::runtime) fn running_domain(runtime: &Runtime) -> DomainName {
    let domain = name::<DomainName>("branches");
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        DomainState {
            labels: nervix_models::EntityLabels::default(),
            id: domain.clone(),
            config: DomainConfig {
                pace: DomainPace::Unpaced,
            },
            status: DomainStatus::Running,
            start_version: 0,
            last_start: DomainStartPoint::Resume,
            clock: None,
            stop: None,
        },
    )]));
    domain
}

/// A relay a fixture's unit reads.
pub(in crate::runtime) struct FixtureInput {
    relay: RelayName,
    services: Arc<RelayBoundaryServices>,
}

impl FixtureInput {
    /// The unparametrized relay `relay`, with places for `places` batches its reader has not taken.
    pub(in crate::runtime) fn new(
        runtime: &Runtime,
        relay: &RelayName,
        places: NonZeroUsize,
    ) -> Self {
        let fanout = RelayBoundaryFanout::unparametrized(places, runtime.executor().held_memory());
        Self {
            relay: relay.clone(),
            services: relay_services_of(fanout),
        }
    }

    /// The end through which the branches of the processor `node` read the relay.
    pub(in crate::runtime) fn branch_readers(
        &self,
        node: &NodeRef,
    ) -> (RelayName, RelayBranchReaders) {
        let readers =
            self.services
                .fanout
                .register_branch_readers(node, AckMode::Attached, Unit::SINGLE);
        (self.relay.clone(), readers)
    }

    /// The end through which the relay's own state task reads it.
    #[cfg(feature = "benchmarks")]
    pub(in crate::runtime) fn state_reader(&self) -> RelayRuntimeFanIn {
        let state = NodeRef::new(ModelKind::Relay, &self.relay);
        self.services
            .fanout
            .register_reader(&state, AckMode::Detached)
    }

    /// Puts `batch` into the relay, as a producer on this node does, and returns once the relay
    /// holds it.
    pub(in crate::runtime) async fn publish(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        batch: RelayRecordBatch,
    ) {
        runtime
            .ingest_stream_boundary_message(domain, &self.relay, &self.services, &batch)
            .await
            .assured("a fixture's unit reads its relay until it is stopped");
        batch.ack_success();
    }

    /// Whether the relay holds a batch its reader has not finished with.
    fn holds_a_batch(&self) -> bool {
        self.services.fanout.outstanding_work_len() != 0
    }
}

/// The services of an unparametrized relay that no other node reads.
fn relay_services_of(fanout: RelayBoundaryFanout) -> Arc<RelayBoundaryServices> {
    Arc::new(RelayBoundaryServices::new(
        fanout,
        &RemoteRuntimeConsumers::default(),
        None,
        RelayPartitioning::Whole,
        Arc::new(AckRootTracker::default()),
    ))
}

/// A task that drains, and acknowledges, everything a fixture's output relay delivers.
pub(in crate::runtime) struct DrainedOutput {
    /// The rows the relay has delivered so far.
    delivered: StdArc<AtomicU64>,
    drain: nervix_primitives::task::JoinHandle<()>,
}

impl DrainedOutput {
    /// Drains what the relay delivers to `downstream`.
    fn of(mut downstream: RelayRuntimeFanIn) -> Self {
        let delivered = StdArc::new(AtomicU64::new(0));
        let drain = nervix_primitives::task::spawn({
            let delivered = delivered.clone();
            async move {
                while let Some(batch) = downstream.recv().await {
                    nervix_primitives::task::consume_budget().await;
                    delivered.fetch_add(batch.message_count(), Ordering::Relaxed);
                    batch.ack_success();
                }
            }
        });
        Self { delivered, drain }
    }

    /// The rows the relay has delivered so far.
    pub(in crate::runtime) fn delivered(&self) -> u64 {
        self.delivered.load(Ordering::Relaxed)
    }

    /// Ends the drain once nothing publishes into the relay anymore.
    pub(in crate::runtime) async fn end(self) {
        self.drain.abort();
        self.drain
            .await
            .discarded("an aborted drain reports only its own cancellation");
    }
}

/// A processor planned and bound as a published plan revision binds it, and its drained output.
pub(in crate::runtime) struct PlannedProcessor {
    pub(in crate::runtime) runtime: Runtime,
    pub(in crate::runtime) domain: DomainName,
    pub(in crate::runtime) node: NodeRef,
    pub(in crate::runtime) inputs: Vec<RelayName>,
    pub(in crate::runtime) schema: Arc<CompiledSchema>,
    pub(in crate::runtime) template: BranchTemplate,
    pub(in crate::runtime) output: DrainedOutput,
}

impl PlannedProcessor {
    pub(in crate::runtime) async fn plan(
        processor_shape: FixtureProcessor,
        execution: FixtureExecution,
    ) -> Self {
        let mut settings = RuntimeSettings::default();
        if execution.behind_data_path {
            settings.vm = nervix_vm::VmSettings::resolve(nervix_vm::VmSettingOverrides {
                inline_row_limit: Some(0),
                ..nervix_vm::VmSettingOverrides::default()
            })
            .assured("an inline row limit of zero is a valid VM setting");
        }
        let runtime =
            Runtime::with_environment(RuntimeEnvironment::transient(execution.executor), settings)
                .assured("a runtime without persistence has no fallible step");
        let domain = running_domain(&runtime);
        let processor = name::<ModelName>("measured");
        let kind = processor_shape.kind();
        let node = NodeRef::new(kind, processor.clone());
        let schema = event_schema();
        let inputs = match processor_shape {
            FixtureProcessor::Correlator(_) => {
                vec![name::<RelayName>("incoming"), name("right")]
            }
            _ => vec![name::<RelayName>("incoming")],
        };
        let output = name::<RelayName>("outgoing");
        let mut relay_schemas = HashMap::default();
        for input in &inputs {
            relay_schemas.insert(input.clone(), schema.clone());
        }
        relay_schemas.insert(output.clone(), schema.clone());
        let fanout = RelayBoundaryFanout::unparametrized(
            NonZeroUsize::new(64).verified("a fixed nonzero capacity"),
            runtime.executor().held_memory(),
        );
        let reader = NodeRef::new(ModelKind::Junction, name::<ModelName>("downstream"));
        let downstream = fanout.register_reader(&reader, AckMode::Attached);
        let mut relay_services = HashMap::default();
        relay_services.insert(output.clone(), relay_services_of(fanout));
        runtime.inner.domain_routings.insert(
            domain.clone(),
            StdArc::new(nervix_primitives::publication::ArcSwap::from_pointee(
                DomainRoutingSnapshot {
                    relay_schemas: relay_schemas.clone(),
                    relay_services: relay_services.clone(),
                    ..DomainRoutingSnapshot::default()
                },
            )),
        );
        if matches!(
            kind,
            ModelKind::Deduplicator | ModelKind::Reorderer | ModelKind::Correlator
        ) {
            // Schedule application publishes the identity a stateful branch's replicated state is
            // keyed by before any branch binds it; a fixture branch needs the same. A build outside
            // the tests refuses a state whose owner run no schedule committed, so the run is not 0.
            runtime.publish_state_assignment(
                DomainNodeRef::node_in(domain.clone(), kind, processor.clone()),
                ScheduledStateAssignment {
                    checkpoint_lineage: nervix_models::CheckpointLineage::new(1),
                    identity: ScheduledStateIdentity {
                        schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                        inferencer_model: None,
                        wasm_state_generations: None,
                    },
                    checkpoint_owners: None,
                },
            );
        }
        let specs = parametrized_node_specs_from_models(
            [
                PlannedModel {
                    kind: ModelKind::Schema,
                    identifier: name("id_key"),
                    model: Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: name("id_key"),
                        fields: vec![SchemaField {
                            name: name("id"),
                            ty: ParseAsType::I64,
                            optional: false,
                            sensitive: false,
                        }],
                    }),
                },
                PlannedModel {
                    kind: ModelKind::Schema,
                    identifier: name("value_key"),
                    model: Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: name("value_key"),
                        fields: vec![SchemaField {
                            name: name("value"),
                            ty: ParseAsType::I64,
                            optional: false,
                            sensitive: false,
                        }],
                    }),
                },
                PlannedModel {
                    kind,
                    identifier: processor.clone(),
                    model: processor_shape.model(&processor, &inputs, &output),
                },
            ]
            .into_iter(),
        );
        let spec = specs
            .processors
            .first()
            .verified("one processor plans one processor spec");
        let template =
            planning::bound_test_template(&runtime, spec, &relay_schemas, &relay_services)
                .await
                .assured("the fixture processor's branch template binds");
        Self {
            runtime,
            domain,
            node,
            inputs,
            schema,
            template,
            output: DrainedOutput::of(downstream),
        }
    }
}

/// One branch of a planned processor run by its production branch task, with the relays it reads.
pub(in crate::runtime) struct ProcessorBranchFixture {
    pub(in crate::runtime) runtime: Runtime,
    pub(in crate::runtime) domain: DomainName,
    pub(in crate::runtime) processor: ModelName,
    /// The branch's input relays, in the order its processor names them. Each holds one batch the
    /// branch has not taken, as a relay does whose statement names no capacity.
    inputs: Vec<FixtureInput>,
    /// The unit's ends of those relays. The branch reads them for as long as they are here.
    _reads: UnitRelays,
    pub(in crate::runtime) schema: Arc<CompiledSchema>,
    pub(in crate::runtime) task: ProcessorBranchTask,
    counters: Arc<NodeQuiesceCounters>,
    output: DrainedOutput,
}

impl ProcessorBranchFixture {
    /// Plans and binds `processor` as a published plan revision does, and starts the task of its
    /// one unparametrized branch.
    pub(in crate::runtime) async fn start(
        processor: FixtureProcessor,
        execution: FixtureExecution,
    ) -> Self {
        let PlannedProcessor {
            runtime,
            domain,
            node,
            inputs,
            schema,
            template,
            output,
        } = PlannedProcessor::plan(processor, execution).await;
        let task = PreparedProcessorBranch::prepare(
            ProcessorRuntimeContext::new(runtime.clone(), domain.clone()),
            &template,
            None,
            ProcessorBranchLifetime::Appeared,
            1,
            crate::runtime::BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .assured("the fixture branch builds")
        .start(std::collections::VecDeque::new(), None);
        let mut fixture_inputs = Vec::with_capacity(inputs.len());
        let mut readers = Vec::with_capacity(inputs.len());
        for relay in &inputs {
            let input = FixtureInput::new(&runtime, relay, NonZeroUsize::MIN);
            readers.push(input.branch_readers(&node));
            fixture_inputs.push(input);
        }
        let counters = runtime.node_quiesce_counters(&domain, node.clone());
        let reads = UnitRelays::read_by_one_branch(readers, counters.clone(), &task);
        Self {
            runtime,
            domain,
            processor: node.identifier,
            inputs: fixture_inputs,
            _reads: reads,
            schema,
            task,
            counters,
            output,
        }
    }

    /// A batch of `rows` rows of input relay `input`: row `n` has `id` `first + n` and the value
    /// `value(n)`, and every row carries the acknowledgement `acks` makes.
    pub(in crate::runtime) fn batch(
        &self,
        first: i64,
        rows: usize,
        value: impl Fn(i64) -> i64,
        acks: impl FnMut() -> AckSet,
    ) -> RelayRecordBatch {
        event_batch(&self.schema, first, vec![0; rows], value, acks)
    }

    /// Puts `batch` into input relay `input`, as a producer on the branch's node does, and returns
    /// once the relay holds it. The relay has room again when the branch has taken the batch.
    pub(in crate::runtime) async fn hand(&self, input: usize, batch: RelayRecordBatch) {
        self.inputs[input]
            .publish(&self.runtime, &self.domain, batch)
            .await;
    }

    /// Whether the branch has not finished every batch it was handed.
    pub(in crate::runtime) fn holds_accepted_work(&self) -> bool {
        // A batch the branch takes counts as the branch's work before it stops counting in its relay.
        for input in &self.inputs {
            if input.holds_a_batch() {
                return true;
            }
        }
        self.counters.admitted_work() != 0
    }

    /// Waits until the branch has finished every batch it was handed.
    pub(in crate::runtime) async fn settled(&self) {
        while self.holds_accepted_work() {
            nervix_primitives::task::yield_now().await;
        }
    }

    /// The rows the output relay has delivered so far.
    pub(in crate::runtime) fn delivered(&self) -> u64 {
        self.output.delivered()
    }

    /// Stops the branch with `mode`, waiting for it as `wait` says, then the output relay.
    pub(in crate::runtime) async fn stop(self, mode: ProcessorBranchStopMode, wait: TaskStopWait) {
        stop_processor_branch_task(
            &self.domain,
            self.processor.clone(),
            &None,
            &self.task,
            mode,
            wait,
        )
        .await;
        self.end().await;
    }

    /// Ends the output relay and its drain once the branch has stopped.
    pub(in crate::runtime) async fn end(self) {
        let Self {
            runtime,
            output,
            task,
            ..
        } = self;
        drop(task);
        output.end().await;
        // The drain and the branch ran on this runtime's services, so they end before them.
        drop(runtime);
    }
}

/// The processor one measurement runs, and what its batches do there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessorBranchBenchmarkCase {
    /// A junction passes every batch on: what the relays and the branch task cost per batch.
    Junction,
    /// The same junction with every batch counted in its branch, as a branch that a parametrizer
    /// partition decides about counts its input: from before the task is handed the batch until the
    /// output relay's reader has answered for it.
    CountedJunction,
    /// A reorderer holds every batch for a millisecond and then releases what it holds in order.
    Reorderer,
    /// A correlator holds a batch of left rows, each under a key of its own, and the next batch,
    /// of right rows, matches every one of them.
    Correlator,
    /// A correlator whose rows all share one key: the first row of each batch pairs with the
    /// earliest row the other side left waiting and acknowledges every other, and the rest of the
    /// batch waits under that key for the next batch.
    CorrelatorOneKey,
}

/// A running branch of the measured processor and the batches the measurement hands it, in turn.
pub struct ProcessorBranchBenchmark {
    fixture: ProcessorBranchFixture,
    batches: Vec<(usize, RelayRecordBatch)>,
    next: usize,
    /// The branch that counts the batches, when the measured case counts them.
    branch: Option<BranchWork>,
}

impl ProcessorBranchBenchmark {
    pub async fn new(case: ProcessorBranchBenchmarkCase, rows: NonZeroUsize) -> Self {
        let processor = match case {
            ProcessorBranchBenchmarkCase::Junction
            | ProcessorBranchBenchmarkCase::CountedJunction => FixtureProcessor::Junction,
            ProcessorBranchBenchmarkCase::Reorderer => FixtureProcessor::Reorderer {
                max_time: "1ms",
                flush: FixtureFlush::Immediate,
            },
            ProcessorBranchBenchmarkCase::Correlator => {
                FixtureProcessor::Correlator(CorrelatorKeying::Id)
            }
            ProcessorBranchBenchmarkCase::CorrelatorOneKey => {
                FixtureProcessor::Correlator(CorrelatorKeying::Value)
            }
        };
        let fixture = ProcessorBranchFixture::start(processor, FixtureExecution::default()).await;
        let rows = rows.get();
        let width = i64::try_from(rows).assured("a benchmark batch is small");
        // Values descend, so a reorderer reorders every row it releases, except where every row of
        // a correlator shares one key.
        let descending = |row: i64| width - row;
        let one_key = |_: i64| 0;
        let mut batches = Vec::with_capacity(2);
        match case {
            ProcessorBranchBenchmarkCase::Junction
            | ProcessorBranchBenchmarkCase::CountedJunction
            | ProcessorBranchBenchmarkCase::Reorderer => {
                batches.push((0, fixture.batch(0, rows, descending, AckSet::empty)));
            }
            ProcessorBranchBenchmarkCase::Correlator => {
                batches.push((0, fixture.batch(0, rows, descending, AckSet::empty)));
                batches.push((1, fixture.batch(0, rows, descending, AckSet::empty)));
            }
            ProcessorBranchBenchmarkCase::CorrelatorOneKey => {
                batches.push((0, fixture.batch(0, rows, one_key, AckSet::empty)));
                batches.push((1, fixture.batch(0, rows, one_key, AckSet::empty)));
            }
        }
        let branch = (case == ProcessorBranchBenchmarkCase::CountedJunction).then(|| {
            let key = BranchKey::from_fields([(
                name("tenant"),
                RuntimeValue::String("measured".to_owned()),
            )])
            .assured("a tenant key has one field");
            let clock = fixture
                .runtime
                .domain_clock_lifecycle(&fixture.domain)
                .assured("the fixture's domain was synchronized");
            BranchWork::new(key, 1, ViewGeneration(1), clock)
        });
        Self {
            fixture,
            batches,
            next: 0,
            branch,
        }
    }

    /// Hands the branch `count` batches and waits until it has finished all of them.
    pub async fn run(&mut self, count: u64) {
        for _ in 0..count {
            nervix_primitives::task::consume_budget().await;
            let (input, batch) = &self.batches[self.next];
            self.next = (self.next + 1) % self.batches.len();
            let mut batch = batch.clone();
            if let Some(branch) = &self.branch {
                let hold = branch
                    .start(WorkOrigin::Accepted)
                    .assured("nothing decides that the measured branch ends");
                batch.acks.count_in(hold);
            }
            self.fixture.hand(*input, batch).await;
        }
        self.fixture.settled().await;
    }

    /// Whether the measured processor passes rows on: hands the branch every batch of the
    /// measurement twice, so a correlator's right batch follows a left one, and waits at most
    /// `within` for its output relay to deliver more rows than it had before.
    pub async fn passes_rows_on(&mut self, within: Duration) -> bool {
        let before = self.fixture.delivered();
        let cycles = u64::try_from(self.batches.len() * 2).assured("two cycles of batches fit u64");
        self.run(cycles).await;
        nervix_primitives::time::timeout(within, async {
            while self.fixture.delivered() <= before {
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .is_ok()
    }

    /// The bytes the node's state memory accounts for now: what the branch retains between
    /// batches, the waiting records and their keys of a correlator included.
    pub fn held_bytes(&self) -> u64 {
        self.fixture.runtime.held_memory_report().total_bytes
    }

    pub async fn stop(self) {
        self.fixture
            .stop(
                ProcessorBranchStopMode::Evict,
                TaskStopWait::Finish {
                    report_after: Duration::from_secs(60),
                },
            )
            .await;
    }
}

/// The work a branch adds for inspections, measured alone: what a reorderer route adds for each
/// batch it takes and releases, and what a correlator side adds for a batch of records that wait
/// and the batch that pairs them, including the copy the branch task takes as each event begins.
pub struct ReadyCopyBenchmark {
    batch: RelayRecordBatch,
    order: Arc<super::ReordererOrdering>,
    route: super::HeldRowsJournal<super::HeldReordererBatch>,
    side: super::HeldRowsJournal<super::HeldCorrelatorRecord>,
    records: Vec<super::RuntimeRow>,
    /// The key every waiting record of the side shares, as the records of one key group do.
    key: super::CorrelationKeyValue,
    /// The materialized values the records observed, which records that arrived together share.
    inputs: Arc<super::CorrelatorSideInputs>,
    /// Where the side lists each waiting record, as each record keeps its own place.
    waiting: Vec<super::HeldEntry>,
}

impl ReadyCopyBenchmark {
    pub fn new(rows: NonZeroUsize) -> Self {
        let schema = event_schema();
        let arrow_schema = schema.arrow_schema();
        let rows = rows.get();
        let values = (0..rows)
            .map(|row| i64::try_from(row).assured("a benchmark batch is small"))
            .collect::<Vec<_>>();
        let column = || -> arrow_array::ArrayRef {
            StdArc::new(arrow_array::Int64Array::from(values.clone()))
        };
        let record_batch =
            arrow_array::RecordBatch::try_new(arrow_schema.clone(), vec![column(), column()])
                .assured("benchmark columns follow the event schema");
        let batch = RuntimeRecordBatch::from_record_batch(arrow_schema, record_batch)
            .assured("benchmark batches carry the exact event schema");
        let batch = RelayRecordBatch::from_runtime_batch(
            schema,
            None,
            batch,
            super::RecordMetadataColumns::from_ingestion_nanos(vec![0; rows]),
            (0..rows).map(|_| AckSet::empty()).collect::<Vec<_>>(),
        )
        .assured("benchmark batches carry one acknowledgement per row");
        let order = Arc::new(super::ReordererOrdering::new(
            values
                .iter()
                .map(|value| super::ReordererRowOrder {
                    key: vec![super::ReorderKeyPart::Int64(*value)],
                    arrival_sequence: u64::try_from(*value).assured("small values fit u64"),
                })
                .collect(),
            None,
        ));
        let records = (0..rows)
            .map(|row| {
                batch
                    .runtime_row(row)
                    .assured("a benchmark batch holds each of its rows")
            })
            .collect();
        Self {
            batch,
            order,
            route: super::HeldRowsJournal::default(),
            side: super::HeldRowsJournal::default(),
            records,
            key: super::CorrelationKeyValue::new(vec![super::ReorderKeyPart::Int64(0)]),
            inputs: super::CorrelatorBranchState::default().side_inputs(HashMap::default()),
            waiting: Vec::with_capacity(rows),
        }
    }

    /// One batch through a reorderer route that releases what it holds after each batch: the copy
    /// taken as the batch's event begins, the batch held, the copy taken as the release begins, and
    /// the journal emptied by the release. Each copy is listed, as the branch task lists a
    /// reorderer's routes in the one small allocation it makes for each event.
    pub fn reorderer_batch(&mut self) {
        let before = std::hint::black_box(Arc::new(vec![self.route.snapshot()]));
        self.route.hold(super::HeldReordererBatch::of(
            &self.batch,
            &self.order,
            nervix_models::Timestamp::from_unix_nanos(0),
        ));
        let releasing = std::hint::black_box(Arc::new(vec![self.route.snapshot()]));
        self.route.clear();
        drop(before);
        drop(releasing);
    }

    /// A batch of records waiting on one correlator side, and the next batch, from the other side,
    /// pairing every one of them: the copy taken as each of the two events begins, each record held
    /// while it waits and released once it pairs.
    pub fn correlator_batches(&mut self) {
        let arriving = std::hint::black_box(self.side.snapshot());
        for record in &self.records {
            self.waiting
                .push(self.side.hold(super::HeldCorrelatorRecord {
                    row: record.clone(),
                    received_at: nervix_models::Timestamp::from_unix_nanos(0),
                    key: self.key.clone(),
                    materialized_state: self.inputs.clone(),
                }));
        }
        let pairing = std::hint::black_box(self.side.snapshot());
        for waiting in self.waiting.drain(..) {
            self.side.release(waiting);
        }
        drop(arriving);
        drop(pairing);
    }
}

/// What a branch task's driver of commands beside an event adds to an event that needs no wait.
pub struct CommandDriverBenchmark {
    commands: mpsc::Receiver<super::ProcessorBranchCommand>,
    _sender: mpsc::Sender<super::ProcessorBranchCommand>,
    boundary: super::processor_branch_events::EventBoundary,
    deferred: super::processor_branch_events::DeferredCommands,
}

impl Default for CommandDriverBenchmark {
    fn default() -> Self {
        let (sender, commands) = mpsc::channel(1);
        Self {
            commands,
            _sender: sender,
            boundary: super::processor_branch_events::EventBoundary {
                held: super::HeldRowsView::Unsupported,
                checkpoints: super::processor_branch_events::CheckpointsWithoutLiveState::of(
                    ModelKind::Junction,
                ),
            },
            deferred: super::processor_branch_events::DeferredCommands::new(
                nervix_primitives::sync::CancellationToken::new(),
            ),
        }
    }
}

impl CommandDriverBenchmark {
    /// Drives one event that finishes in its first poll beside the branch's commands.
    pub async fn beside_commands(&mut self, value: u64) -> u64 {
        let event = std::pin::pin!(async move { value });
        match super::processor_branch_events::run_beside_commands(
            event,
            &mut self.commands,
            &self.boundary,
            &mut self.deferred,
        )
        .await
        {
            super::processor_branch_events::EventEnd::Finished(value) => value,
            super::processor_branch_events::EventEnd::Dropped(_) => {
                panic!("nothing drops the benchmark's branch")
            }
        }
    }

    /// Awaits the same event directly, as the branch task did before it served commands beside
    /// its events.
    pub async fn directly(&mut self, value: u64) -> u64 {
        async move { value }.await
    }
}
