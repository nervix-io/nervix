//! A restarted processor resumes every branch and open window its checkpoints hold, or none of them
//! until a later attempt can, and offers its replicas the lifecycle that names a new branch.

use std::{
    collections::{BTreeSet, VecDeque},
    time::Duration,
};

use ahash::HashMap;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use nervix_interconnect::BranchDecisionKind;
use nervix_models::{
    ClusterNodeName, CommandExecutionReference, ModelKind, ModelName, ParametrizerName,
    ParseAsType, RelayName, WasmStateResetReason, WasmStateResetScope,
};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, StdArc, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

use super::*;
use crate::{
    runtime::{
        parametrizer_partition::TestBranchPartition,
        processor_branch_task::{
            PreparedProcessorBranch, ProcessorBranchLifetime, ProcessorBranchStopMode,
            ProcessorBranchTask, ProcessorNodeChannels, run_processor_node_runtime,
            stop_processor_branch_task,
        },
        processor_partition_moves::{
            ClaimProgress, ClaimedKey, ProcessorPartitionMoves, ReleasedProcessorBranch,
        },
        processor_template::RetainedStateOpening,
        window_state::{
            WindowSnapshotSchemas, decode_window_processor_snapshot,
            encode_window_processor_snapshot,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckProgress, AckSet},
    runtime_schema::{
        RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow, RuntimeValue, test_runtime_row,
    },
};

const WAIT: Duration = Duration::from_secs(30);

/// One branch a stopped node left behind: its lifetime and the single row of the window it had
/// open.
struct OpenBranch {
    key: Option<BranchKey>,
    incarnation: u64,
    latency: i64,
}

/// A window processor over `events`, parametrized by tenant, whose three-message windows count each
/// branch's latencies into `summaries`.
struct OpenWindowFixture {
    processor: ModelName,
    input_relay: RelayName,
    input_schema: Arc<CompiledSchema>,
    output_relay: RelayName,
    output_schema: Arc<CompiledSchema>,
    plan: WindowAccumulatorPlan,
    template: BranchTemplate,
    /// What every window copy the fixture stores records about the rows it lacks.
    copy: WindowCopy,
}

/// A processor task the fixture started, with the channels that drive it.
struct RunningProcessor {
    commands: mpsc::Sender<ProcessorNodeCommand>,
    reads: mpsc::Sender<ProcessorUnitRead>,
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl OpenWindowFixture {
    fn new() -> Self {
        Self::compiled_with(nervix_vm::CompileOptions::default())
    }

    /// The same window processor whose aggregate runs every batch on the executor's data class,
    /// so a branch whose batch finds that class full waits for a place before it takes a command.
    fn offloaded() -> Self {
        Self::compiled_with(nervix_vm::CompileOptions {
            settings: offloaded_vm_settings(),
            ..nervix_vm::CompileOptions::default()
        })
    }

    /// The same window processor on a node that takes over from a lost owner: its branches follow
    /// the parametrizer `by_tenant`, and every window copy it holds was published while its branch
    /// ran.
    fn promoted() -> Self {
        let mut fixture = Self::new();
        fixture.template.parametrizer = Some(named("by_tenant"));
        fixture.copy = WindowCopy::Running {
            published_at: Timestamp::from_unix_nanos(1_000),
        };
        fixture
    }

    fn compiled_with(options: nervix_vm::CompileOptions) -> Self {
        let processor = named::<ModelName>("open_windows");
        let input_relay = named::<RelayName>("events");
        let output_relay = named::<RelayName>("summaries");
        let input_schema = test_schema(&[("latency", ParseAsType::I64)]);
        let output_schema = test_schema(&[("samples", ParseAsType::I64)]);
        let mut relay_schemas = HashMap::default();
        relay_schemas.insert(input_relay.clone(), input_schema.clone());
        relay_schemas.insert(output_relay.clone(), output_schema.clone());
        let aggregate = window_aggregate(
            "SET samples = COUNT(input.latency)",
            &output_schema.arrow_schema(),
        );
        let compiled = CompiledWindowAggregateProgram::compile(
            &aggregate,
            std::slice::from_ref(&input_relay),
            &output_relay,
            &relay_schemas,
            None,
            options,
        )
        .expect("the window aggregate compiles against its relays");
        let plan = WindowAccumulatorPlan::new([&compiled.route], None, None);
        let window = RelayProcessorTemplate {
            kind: ModelKind::WindowProcessor,
            processor: processor.clone(),
            input_relays: vec![input_relay.clone()],
            input_collect_policies: HashMap::default(),
            from_where: HashMap::default(),
            compiled_from_where: HashMap::default(),
            filter_where: None,
            compiled_filter_where: HashMap::default(),
            materialized_state: Vec::new(),
            operation: RelayProcessorOperationTemplate::WindowProcessor {
                output_routes: RelayProcessorOutputsTemplate {
                    routes: vec![RelayProcessorOutputTemplate {
                        output_relay: output_relay.clone(),
                        construction: nervix_models::RouteConstruction::default(),
                        flush_policy: None,
                        compiled_program: None,
                    }],
                },
                input_schema: input_schema.clone(),
                width_messages: Some(3),
                step_messages: Some(3),
                width_duration: None,
                step_duration: None,
                aggregate,
                plan: plan.clone(),
                compiled_aggregates: vec![compiled],
            },
        };
        let template = BranchTemplate {
            revision: ProcessorPlanRevision::new(),
            owner: NodeUnitRef::new(
                NodeRef::new(ModelKind::WindowProcessor, RelayName::from(&processor)),
                Unit::SINGLE,
            ),
            root_relay: input_relay.clone(),
            // These isolated processor tests feed keyed batches directly, without the
            // ingestor entry point that would place them with a scheduled parametrizer.
            // Owner-following is covered by the cluster branch-owner scenarios.
            parametrizer: None,
            branch_ttl: None,
            branch_max_branches: None,
            relays: [(
                output_relay.clone(),
                RelayProcessorRelayTemplate {
                    services: test_relay_boundary_services(),
                },
            )]
            .into_iter()
            .collect(),
            processors: [(processor.clone(), window)].into_iter().collect(),
            wasm_state_reset: None,
            partition_transition: None,
        };
        Self {
            processor,
            input_relay,
            input_schema,
            output_relay,
            output_schema,
            plan,
            template,
            copy: WindowCopy::Final,
        }
    }

    /// Have the window close once its oldest row is `width` old, instead of by count.
    fn close_by_time(&mut self, width: Duration) {
        let window = self
            .template
            .processors
            .get_mut(&self.processor)
            .expect("the template declares the fixture's processor");
        let RelayProcessorOperationTemplate::WindowProcessor {
            width_messages,
            step_messages,
            width_duration,
            step_duration,
            ..
        } = &mut window.operation
        else {
            panic!("the fixture's processor is a window");
        };
        *width_messages = None;
        *step_messages = None;
        *width_duration = Some(width);
        *step_duration = Some(width);
    }

    /// A runtime over a fresh state database whose admitted work goes through `executor`, with
    /// the fixture's domain installed and its processor's state identity published.
    fn runtime(&self, executor: Executor, directory: &tempfile::TempDir) -> (Runtime, DomainName) {
        let database = fjall::Database::builder(directory.path())
            .open()
            .expect("the state database opens");
        let environment = RuntimeEnvironment {
            db: Some(database),
            ..RuntimeEnvironment::transient(executor)
        };
        let settings = RuntimeSettings::resolve(Some(Duration::from_secs(60)), None)
            .expect("the runtime settings declare no validation");
        let runtime = Runtime::with_environment(environment, settings)
            .expect("the runtime opens its state store");
        let domain = domain("restarted");
        install_unpaced_test_domain(&runtime, &domain);
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::WindowProcessor,
            self.processor.clone(),
        );
        (runtime, domain)
    }

    /// Publishes the input and output schemas and runs the relay owner that receives completed
    /// windows, so it can resolve the acknowledgements of rows contained in them.
    fn start_output(&self, runtime: &Runtime, domain: &DomainName) -> RelayOwnerTask {
        runtime.inner.domain_routings.insert(
            domain.clone(),
            StdArc::new(ArcSwap::from_pointee(DomainRoutingSnapshot {
                relay_schemas: [
                    (self.input_relay.clone(), self.input_schema.clone()),
                    (self.output_relay.clone(), self.output_schema.clone()),
                ]
                .into_iter()
                .collect(),
                ..DomainRoutingSnapshot::default()
            })),
        );
        let output = self
            .template
            .relays
            .get(&self.output_relay)
            .expect("the template declares the fixture's output relay");
        runtime
            .spawn_relay_owner_task(
                domain,
                &self.output_relay,
                Unit::SINGLE,
                output.services.clone(),
                None,
            )
            .expect("the fixture's relay has one owner unit")
    }

    fn window_placement(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        branch: &Option<BranchKey>,
    ) -> RuntimeStatePlacement {
        runtime
            .state_placement_for_unit(
                domain,
                RuntimeStateKind::WindowProcessor,
                ModelKind::WindowProcessor,
                self.processor.clone(),
                self.template.owner.unit,
                branch.clone(),
            )
            .expect("the window processor's unit has a published state identity")
    }

    /// Store what a node writes before it stops: the processor's branch lifecycle at revision
    /// `lsm`, naming every branch with its lifetime, and the window each branch has open.
    async fn store_checkpoints(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        lsm: u64,
        branches: &[OpenBranch],
    ) {
        let store = runtime
            .inner
            .state_store
            .clone()
            .expect("the runtime has a state store");
        let mut lifetimes = Vec::with_capacity(branches.len());
        for branch in branches {
            lifetimes.push(BranchSnapshotEntry {
                key: branch.key.clone(),
                last_ingestion: Timestamp::from_unix_nanos(1_000),
                incarnation: branch.incarnation,
            });
            let window = self.open_window(runtime.executor(), branch).await;
            store
                .persist_latest_snapshot(
                    &self.window_placement(runtime, domain, &branch.key),
                    1,
                    &window,
                )
                .expect("the open window checkpoint is stored");
        }
        let lifecycle =
            encode_branch_lru_snapshot(&lifetimes).expect("a current branch lifecycle encodes");
        let placement = branch_lru_placement(runtime, domain, &self.template)
            .expect("the window processor's lifecycle is placed");
        store
            .persist_latest_snapshot(&placement, lsm, &lifecycle)
            .expect("the branch lifecycle checkpoint is stored");
    }

    /// The checkpoint of the window `branch` has open: one row, opened by its lifetime.
    async fn open_window(&self, executor: &Executor, branch: &OpenBranch) -> Vec<u8> {
        let at = Timestamp::from_unix_nanos(1_000);
        let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(at, at);
        let record = test_runtime_row([("latency".to_string(), RuntimeValue::I64(branch.latency))])
            .with_metadata(metadata.clone());
        let argument_schema = WindowArgumentColumns::snapshot_schema(&self.plan);
        let argument: ArrayRef = StdArc::new(Int64Array::from(vec![Some(branch.latency)]));
        let arguments = RecordBatch::try_new(argument_schema.clone(), vec![argument])
            .expect("the argument column matches its plan");
        let arguments = RuntimeRecordBatch::from_record_batch(argument_schema, arguments)
            .expect("the argument batch has its declared schema");
        let arguments = RuntimeRow::new(Arc::new(arguments), 0, metadata)
            .expect("the argument batch has one row");
        let window = WindowProcessorStateSnapshot {
            live_private_bytes: 0,
            retained: None,
            private: None,
            entries: vec![WindowEntrySnapshot {
                sequence: 0,
                timestamp: at,
                key: branch.key.clone(),
                record,
                arguments,
            }],
            next_sequence: 1,
            incarnation: Some(branch.incarnation),
            accumulators: vec![WindowAccumulatorSnapshot::Retained],
            copy: self.copy,
            pace: crate::runtime::window_state::WindowSavePace::Interval,
        };
        encode_window_processor_snapshot(&window, 1, executor)
            .await
            .expect("a current window checkpoint seals")
    }

    /// The latencies of the rows the window `branch` last published while its lifetime is
    /// `incarnation`, or nothing when that lifetime no longer owns the window.
    async fn published_latencies(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        branch: &Option<BranchKey>,
        incarnation: u64,
    ) -> Option<Vec<i64>> {
        let state = runtime
            .replicated_window_processor_state(self.window_placement(runtime, domain, branch))
            .expect("the window state is placed");
        let published = state
            .latest_snapshot(runtime.executor())
            .await
            .expect("the published window encodes");
        let input = self.input_schema.arrow_schema();
        let arguments = WindowArgumentColumns::snapshot_schema(&self.plan);
        let window = decode_window_processor_snapshot(
            &published.payload,
            runtime.executor(),
            WindowSnapshotSchemas {
                input: &input,
                arguments: &arguments,
            },
            incarnation,
        )
        .await
        .expect("the published window decodes")?;
        let mut latencies = Vec::with_capacity(window.entries.len());
        for entry in &window.entries {
            let latency = entry
                .record
                .value("latency")
                .expect("the retained row has its latency column");
            let Some(RuntimeValue::I64(latency)) = latency else {
                panic!("a retained latency is an I64, found {latency:?}");
            };
            latencies.push(latency);
        }
        Some(latencies)
    }

    /// Build and start the branch of `key` in the lifetime `incarnation`, as a unit does that
    /// restores the branch from its list (`Restored`) or builds it for a key it has no branch for
    /// (`Appeared`).
    async fn build_branch(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        key: &Option<BranchKey>,
        lifetime: ProcessorBranchLifetime,
        incarnation: u64,
    ) -> ProcessorBranchTask {
        PreparedProcessorBranch::prepare(
            ProcessorRuntimeContext::new(runtime.clone(), domain.clone()),
            &self.template,
            key.clone(),
            lifetime,
            incarnation,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .expect("the window branch builds")
        .start(VecDeque::new())
    }

    /// End the branch `task` runs for `key` in `mode`, as its unit ends it.
    async fn end_branch(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        key: &Option<BranchKey>,
        task: &ProcessorBranchTask,
        mode: ProcessorBranchStopMode,
    ) {
        stop_processor_branch_task(
            domain,
            self.processor.clone(),
            key,
            task,
            mode,
            runtime.graceful_task_stop(),
        )
        .await;
    }

    fn input_batch(
        &self,
        branch: &Option<BranchKey>,
        latency: i64,
        acks: AckSet,
    ) -> RelayRecordBatch {
        RelayRecordBatch::single(
            self.input_schema.clone(),
            branch.clone(),
            test_runtime_row([("latency".to_string(), RuntimeValue::I64(latency))]),
            acks,
        )
        .expect("the input batch builds")
    }

    /// Start the processor's task over `input` on `runtime`, resuming `handoffs` when it has any.
    fn start(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        input: &RelayBroadcast<RelayRecordBatch>,
        handoffs: Vec<ProcessorBranchHandoff>,
    ) -> RunningProcessor {
        self.spawn(
            runtime,
            domain,
            input,
            handoffs,
            false,
            Duration::from_secs(60),
        )
    }

    /// Start the processor's task over `input` on `runtime`, scanning its branches for expiry
    /// every `interval`.
    fn start_scanning_every(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        input: &RelayBroadcast<RelayRecordBatch>,
        interval: Duration,
    ) -> RunningProcessor {
        self.spawn(runtime, domain, input, Vec::new(), false, interval)
    }

    /// Start the processor's task over `input` on `runtime` as a unit in its template's partition
    /// transition, whose claim tasks report through the task's own commands.
    fn start_in_transition(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        input: &RelayBroadcast<RelayRecordBatch>,
    ) -> RunningProcessor {
        self.spawn(
            runtime,
            domain,
            input,
            Vec::new(),
            true,
            Duration::from_secs(60),
        )
    }

    fn spawn(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        input: &RelayBroadcast<RelayRecordBatch>,
        handoffs: Vec<ProcessorBranchHandoff>,
        in_transition: bool,
        expiration_scan_interval: Duration,
    ) -> RunningProcessor {
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (commands, command_rx) = mpsc::channel(1);
        let (reads, read_rx) = mpsc::channel(1);
        let claim_reports = if in_transition {
            Some(commands.clone())
        } else {
            None
        };
        let task = nervix_primitives::task::spawn(run_processor_node_runtime(
            ProcessorRuntimeContext::new(runtime.clone(), domain.clone()),
            self.template.clone(),
            vec![(
                self.input_relay.clone(),
                RelayRuntimeFanIn::new(input.new_receiver()),
            )],
            shutdown_rx,
            ProcessorNodeChannels {
                commands: command_rx,
                reads: read_rx,
                claim_reports,
            },
            handoffs,
            expiration_scan_interval,
        ));
        RunningProcessor {
            commands,
            reads,
            shutdown,
            task,
        }
    }
}

impl RunningProcessor {
    async fn checkpoint(&self) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
        timeout(
            WAIT,
            ScheduledNodeTask::checkpoint_via(
                &self.commands,
                ProcessorCheckpointPurpose::OwnershipHandoff,
            ),
        )
        .await
        .expect("the processor answers its checkpoint")
    }

    /// The lifecycle the processor checkpoints once its restore has installed its branches.
    async fn restored_lifecycle(&self) -> PersistedRuntimeStateEntry {
        timeout(WAIT, async {
            loop {
                match ScheduledNodeTask::checkpoint_via(
                    &self.commands,
                    ProcessorCheckpointPurpose::OwnershipHandoff,
                )
                .await
                {
                    Ok(lifecycle) => return lifecycle,
                    Err(error) => {
                        assert!(
                            matches!(
                                error.current_context(),
                                OwnershipHandoffError::BranchesUnrestored { .. }
                            ),
                            "only a pending restore refuses a checkpoint, found {error:?}"
                        );
                        sleep(Duration::from_millis(20)).await;
                    }
                }
            }
        })
        .await
        .expect("a later attempt restores the processor's branches")
    }

    /// Wait until the processor runs exactly `branches`, in any order, once its restore has
    /// installed the branches it brought back.
    async fn until_it_runs(&self, branches: &[(Option<BranchKey>, u64)]) {
        timeout(WAIT, async {
            loop {
                let running = branch_lifetimes(&self.restored_lifecycle().await);
                if running.len() == branches.len()
                    && branches.iter().all(|branch| running.contains(branch))
                {
                    return;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the processor ends the branches its partition does not hold, and keeps the others")
    }

    async fn reset_command(
        &self,
        command: impl FnOnce(
            oneshot::Sender<error_stack::Result<(), WasmStateResetRuntimeError>>,
        ) -> ProcessorNodeCommand,
    ) -> error_stack::Result<(), WasmStateResetRuntimeError> {
        let (response, answer) = oneshot::channel();
        self.commands
            .send(command(response))
            .await
            .expect("the processor takes its command");
        timeout(WAIT, answer)
            .await
            .expect("the processor answers its command")
            .expect("the processor keeps its response")
    }

    /// The branches the processor names for an inspection that reads `selection`, in the order it
    /// names them, or its refusal.
    async fn inspected_branches(
        &self,
        selection: nervix_models::StateInspectionBranchSelection,
    ) -> error_stack::Result<Vec<Option<BranchKey>>, BranchStateReadError> {
        let (response, answer) = oneshot::channel();
        self.reads
            .send(ProcessorUnitRead::SelectStateBranches {
                selection,
                response,
            })
            .await
            .expect("the processor takes its read");
        let selected = timeout(WAIT, answer)
            .await
            .expect("the processor answers its read")
            .expect("the processor keeps its response")?;
        let mut keys = Vec::with_capacity(selected.branches.len());
        for branch in selected.branches {
            keys.push(branch.key);
        }
        Ok(keys)
    }

    async fn handoff(self) -> Vec<ProcessorBranchHandoff> {
        let (response, handoffs) = oneshot::channel();
        self.commands
            .send(ProcessorNodeCommand::Handoff { response })
            .await
            .expect("the processor takes its handoff");
        let handoffs = timeout(WAIT, handoffs)
            .await
            .expect("the processor hands its branches over")
            .expect("the processor keeps its response");
        timeout(WAIT, self.task)
            .await
            .expect("the processor task stops")
            .expect("the processor task joins");
        drop(self.shutdown);
        handoffs
    }

    async fn stop(self) {
        self.shutdown.send_replace(true);
        timeout(WAIT, self.task)
            .await
            .expect("the processor task stops")
            .expect("the processor task joins");
    }
}

/// Schedules the parametrizer `by_tenant` in `domain`, through which a unit finds the partition
/// that decides about a key's branch.
fn schedule_parametrizer(runtime: &Runtime, domain: &DomainName) {
    let key_schema = nervix_models::Model::Schema(nervix_models::CreateSchema {
        labels: Default::default(),
        name: named("tenant_key"),
        fields: vec![nervix_models::SchemaField {
            name: named("tenant"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }],
    });
    let parametrizer = nervix_models::Model::Parametrizer(nervix_models::CreateParametrizer {
        labels: Default::default(),
        name: named("by_tenant"),
        schema: named("tenant_key"),
        ttl: "5m".to_string(),
        partitions: nervix_models::ParametrizerPartitions::ONE,
        max_branches: nonzero_ext::nonzero!(1024u64),
    });
    install_test_domain_execution(
        runtime,
        domain,
        vec![scheduled_model(key_schema), scheduled_model(parametrizer)],
        DomainRoutingSnapshot::default(),
    );
}

/// Every byte of `executor`'s bulk memory but one, held until the test releases it, so the next
/// charge that needs more waits, and takes the one byte left as it starts waiting.
struct HeldBulkMemory {
    executor: Executor,
    _held: nervix_execution::Reservation,
}

impl HeldBulkMemory {
    fn hold(executor: &Executor) -> Self {
        let free = executor
            .memory(nervix_execution::MemoryClass::Bulk)
            .available_bytes();
        let held = executor
            .try_reserve(
                nervix_execution::MemoryClass::Bulk,
                free.checked_sub(1)
                    .assured("an idle bulk class has more than one byte free"),
            )
            .assured("the idle bulk class admits all but one byte of its free room");
        Self {
            executor: executor.clone(),
            _held: held,
        }
    }

    /// Whether a charge waits for the room the hold keeps: a waiting charge takes the byte left.
    fn has_waiter(&self) -> bool {
        self.executor
            .memory(nervix_execution::MemoryClass::Bulk)
            .available_bytes()
            == 0
    }

    fn release(self) {}
}

/// Run one attempt of `restore` to its end and install what it built, as the processor task does
/// when nothing it opens waits for capacity.
async fn attempt_once(
    restore: &mut PendingProcessorBranchRestore,
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    instances: &mut ProcessorBranches,
    last_persisted_lru_lsm: &mut u64,
) -> error_stack::Result<WindowRecoveries, ProcessorBranchTaskError> {
    let mut attempt = restore.begin(context, template);
    while let AttemptProgress::Waiting = attempt.run_until_waiting().await {
        attempt.until_no_longer_waiting().await;
    }
    restore.finish(
        attempt,
        context,
        template,
        instances,
        last_persisted_lru_lsm,
    )
}

fn branch_lifetimes(lifecycle: &PersistedRuntimeStateEntry) -> Vec<(Option<BranchKey>, u64)> {
    decode_branch_lru_snapshot(&lifecycle.payload)
        .expect("the processor's lifecycle decodes")
        .into_iter()
        .map(|entry| (entry.key, entry.incarnation))
        .collect()
}

/// The value of the counter `name` of the fixture's window on this node, or nothing while nothing
/// has counted it.
fn window_counter(runtime: &Runtime, name: &str) -> Option<u64> {
    let text = runtime.inner.metrics.prometheus_text();
    let series = format!("{name}{{");
    for sample in text.lines() {
        if !sample.starts_with(&series) || !sample.contains("window=\"open_windows\"") {
            continue;
        }
        let (_, value) = sample
            .rsplit_once(' ')
            .expect("a sample ends with its value");
        return Some(value.parse().expect("a counter counts whole events"));
    }
    None
}

async fn ack_outcome(mut completion: AckCompletion) -> AckOutcome {
    timeout(WAIT, async {
        loop {
            if let AckProgress::Complete(outcome) = completion.wait_for_progress().await {
                return outcome;
            }
        }
    })
    .await
    .expect("the input is settled")
}

/// A window processor unit whose branch's keys move between units parks the input of a key that may
/// lie in another unit. When the transition retires, every key lies in its partition, so the unit
/// runs that input where it waits and withdraws its published holdings.
#[nervix_primitives::test]
async fn a_retired_transition_runs_the_input_its_processor_unit_parked() {
    let mut fixture = OpenWindowFixture::new();
    let unit = Unit::partition(5);
    let partitions = |count: u16| {
        nervix_models::ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).expect("the test counts are positive"),
        )
    };
    // Unit 5 of a parametrizer growing from four partitions to eight: four placed `beta` in unit 1.
    let transition = partition_claims::UnitPartitionTransition {
        parametrizer: named::<ParametrizerName>("by_tenant"),
        epoch: nervix_models::PartitionEpochNumber::FIRST.next(),
        current: RelayPartitioning::of_partitions(partitions(8)),
        previous: RelayPartitioning::of_partitions(partitions(4)),
        unit,
    };
    fixture.template.owner = NodeUnitRef::new(fixture.template.owner.node.clone(), unit);
    fixture.template.partition_transition = Some(transition.clone());
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    // A schedule publishes the state identity of each unit it places; the fixture's covers only
    // the single unit.
    runtime.publish_unit_state_assignment(
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::WindowProcessor,
                fixture.processor.clone(),
            ),
            unit,
        ),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                inferencer_model: None,
                wasm_state_generations: None,
            },
            checkpoint_owners: None,
        },
    );
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start_in_transition(&runtime, &domain, &input);
    let held = || {
        runtime.partition_transition_holdings(&domain, &transition.parametrizer, transition.epoch)
    };
    timeout(WAIT, async {
        while held().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the unit publishes its holdings once it restored its branches");

    let beta = string_branch_key("tenant", "beta");
    input
        .broadcast(fixture.input_batch(&beta, 20, AckSet::empty()))
        .await
        .expect("the input queues");
    // A checkpoint first takes every queued input. No unit of the previous count answers in this
    // runtime, so `beta`'s input waits for the catalog of the keys they hold.
    let parked = processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    assert_eq!(
        branch_lifetimes(&parked),
        Vec::new(),
        "an input whose key may lie in another unit waits for its key's state"
    );

    processor
        .commands
        .send(ProcessorNodeCommand::PartitionTransitionRetired)
        .await
        .expect("the processor takes its retirement");
    let retired = processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    let lifetimes = branch_lifetimes(&retired);
    assert_eq!(
        lifetimes
            .iter()
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>(),
        vec![beta],
        "a retired unit runs the input it parked, which begins its key there"
    );
    assert!(
        held().is_empty(),
        "a retired unit withdraws the holdings it published"
    );
    processor.stop().await;
}

/// A unit in a partition transition whose claim brings a key's state while the node's bulk class
/// is full builds the key's branch as an attempt. The build waits for a place rather than being
/// refused or tried again later. While it waits, the unit answers its commands and keeps the key's
/// input parked. Once a place frees, the branch installs with the window the claim brought and runs
/// the input the key parked.
#[nervix_primitives::test]
async fn a_claimed_branch_that_finds_the_bulk_class_full_waits_for_a_place_while_its_unit_answers()
{
    use nervix_models::StateInspectionBranchSelection as Selection;

    let mut fixture = OpenWindowFixture::new();
    let unit = Unit::partition(5);
    let partitions = |count: u16| {
        nervix_models::ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).expect("the test counts are positive"),
        )
    };
    // Unit 5 of a parametrizer growing from four partitions to eight: four placed `beta` in unit 1.
    let transition = partition_claims::UnitPartitionTransition {
        parametrizer: named::<ParametrizerName>("by_tenant"),
        epoch: nervix_models::PartitionEpochNumber::FIRST.next(),
        current: RelayPartitioning::of_partitions(partitions(8)),
        previous: RelayPartitioning::of_partitions(partitions(4)),
        unit,
    };
    fixture.template.owner = NodeUnitRef::new(fixture.template.owner.node.clone(), unit);
    fixture.template.partition_transition = Some(transition.clone());
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    runtime.publish_unit_state_assignment(
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::WindowProcessor,
                fixture.processor.clone(),
            ),
            unit,
        ),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                inferencer_model: None,
                wasm_state_generations: None,
            },
            checkpoint_owners: None,
        },
    );
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start_in_transition(&runtime, &domain, &input);
    let held = || {
        runtime.partition_transition_holdings(&domain, &transition.parametrizer, transition.epoch)
    };
    timeout(WAIT, async {
        while held().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the unit publishes its holdings once it restored its branches");

    // A claim that brings a key's state stores the window under this unit's placements before it
    // reports.
    let beta = string_branch_key("tenant", "beta");
    let claimed = OpenBranch {
        key: beta.clone(),
        incarnation: 4,
        latency: 100,
    };
    let window = fixture.open_window(runtime.executor(), &claimed).await;
    runtime
        .inner
        .state_store
        .clone()
        .expect("the runtime has a state store")
        .persist_latest_snapshot(
            &fixture.window_placement(&runtime, &domain, &beta),
            1,
            &window,
        )
        .expect("the claimed window checkpoint is stored");
    input
        .broadcast(fixture.input_batch(&beta, 20, AckSet::empty()))
        .await
        .expect("the input queues");
    // A checkpoint first takes every queued input, so `beta`'s input is parked once it answers.
    let parked = processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    assert_eq!(
        branch_lifetimes(&parked),
        Vec::new(),
        "an input whose key may lie in another unit waits for its key's state"
    );
    let beta_key = beta.clone().expect("beta is a concrete key");
    processor
        .commands
        .send(ProcessorNodeCommand::PartitionClaim(
            ClaimProgress::CatalogRead(Ok(partition_claims::ReadCatalog::naming([
                partition_claims::CatalogedKey {
                    key: beta_key.clone(),
                    holder: Unit::partition(1),
                },
            ]))),
        ))
        .await
        .expect("the processor takes the catalog its peers answered");

    let filled = HeldBulkMemory::hold(&executor);
    processor
        .commands
        .send(ProcessorNodeCommand::PartitionClaim(
            ClaimProgress::Claimed {
                key: beta_key,
                result: Ok(ClaimedKey::Installed {
                    holder: Unit::partition(1),
                    incarnation: 4,
                    last_activity: Timestamp::from_unix_nanos(1_000),
                }),
            },
        ))
        .await
        .expect("the processor takes the claim's report");
    timeout(WAIT, async {
        while !filled.has_waiter() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the claimed branch's window waits for room in the full bulk memory class");
    let inspected = processor
        .inspected_branches(Selection::All)
        .await
        .expect("a unit whose claimed branch waits for a place still names its branches");
    assert_eq!(
        inspected,
        Vec::new(),
        "the claimed branch is not installed while its window waits for a place"
    );
    let waiting = processor
        .checkpoint()
        .await
        .expect("a unit whose claimed branch waits for a place still checkpoints");
    assert_eq!(
        branch_lifetimes(&waiting),
        Vec::new(),
        "a unit checkpoints no branch for a key whose install still waits"
    );
    assert!(
        filled.has_waiter(),
        "the claimed branch still waits for a place while its unit answers"
    );

    filled.release();
    timeout(WAIT, async {
        loop {
            let inspected = processor
                .inspected_branches(Selection::All)
                .await
                .expect("the unit names its branches");
            if inspected == vec![beta.clone()] {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the claimed branch installs once a place frees");
    let installed = processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    assert_eq!(
        branch_lifetimes(&installed),
        vec![(beta.clone(), 4)],
        "the claimed branch resumes with the lifetime its holder gave it"
    );
    // The input its key parked runs once a stored lifecycle names the key.
    timeout(WAIT, async {
        while fixture
            .published_latencies(&runtime, &domain, &beta, 4)
            .await
            != Some(vec![100, 20])
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the claimed branch keeps the claimed window and runs the input its key parked");
    processor.stop().await;
}

/// A unit that released a key and then has the key's origin confirmed here resumes the key's
/// retained branch. The built branch is installed only while the released slot still holds the
/// lifetime it was built for: a forget, or the slot's expiry, can end the slot while the build waits
/// for capacity, and then nothing is installed, so the key does not run here beside its claimant.
#[nervix_primitives::test]
async fn a_resumed_branch_is_installed_only_while_its_released_slot_holds_its_lifetime() {
    let mut fixture = OpenWindowFixture::new();
    let unit = Unit::partition(5);
    let partitions = |count: u16| {
        nervix_models::ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).expect("the test counts are positive"),
        )
    };
    let transition = partition_claims::UnitPartitionTransition {
        parametrizer: named::<ParametrizerName>("by_tenant"),
        epoch: nervix_models::PartitionEpochNumber::FIRST.next(),
        current: RelayPartitioning::of_partitions(partitions(8)),
        previous: RelayPartitioning::of_partitions(partitions(4)),
        unit,
    };
    fixture.template.owner = NodeUnitRef::new(fixture.template.owner.node.clone(), unit);
    fixture.template.partition_transition = Some(transition.clone());
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    runtime.publish_unit_state_assignment(
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::WindowProcessor,
                fixture.processor.clone(),
            ),
            unit,
        ),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                inferencer_model: None,
                wasm_state_generations: None,
            },
            checkpoint_owners: None,
        },
    );
    let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    let template = Arc::new(fixture.template.clone());
    let (commands, _command_rx) = mpsc::channel(1);
    let beta = string_branch_key("tenant", "beta");
    let beta_key = beta.clone().expect("beta is a concrete key");
    let released_at = Timestamp::from_unix_nanos(1_000);

    for forgotten_while_building in [false, true] {
        let mut instances = ProcessorBranches::new();
        instances.insert_restored(
            beta.clone(),
            released_at,
            4,
            ProcessorBranchSlot::Released(ReleasedProcessorBranch {
                last_activity: released_at,
                incarnation: 4,
                checkpoints: Vec::new(),
            }),
        );
        let mut moves = ProcessorPartitionMoves::begin(
            &runtime,
            &domain,
            &template,
            transition.clone(),
            &instances,
            commands.clone(),
            4,
        );
        let outcome = moves.progress(
            &context,
            &template,
            &mut instances,
            ClaimProgress::Located {
                key: beta_key.clone(),
                result: Ok(Some(unit)),
            },
        );
        let Some(install) = outcome.install else {
            panic!("a released key whose origin is confirmed here resumes its retained branch");
        };
        let built = install.begin(&context, &template).outcome().await;
        if forgotten_while_building {
            instances.remove(&beta);
        }
        moves.finish_install(&context, &template, &mut instances, install, built);
        let installed = match instances.get(&beta) {
            Some(slot) => slot.live().is_some(),
            None => false,
        };
        assert_eq!(
            installed, !forgotten_while_building,
            "a resumed branch is installed exactly when its released slot outlived its build \
             (forgotten while building: {forgotten_while_building})"
        );
    }
}

/// A processor whose input brings a key it has no branch for builds that branch as an attempt. A
/// build that waits for capacity, as an inferencer's does while it reads its carried state, goes on
/// on a task of its own. Here a window's build waits instead, because the test stores window state
/// under the very lifetime the new branch is built for, so the build decodes it on the full bulk
/// class. While the build waits the processor takes no new input and still names its branches for
/// an inspection. A checkpoint follows the build, and once a place frees the branch installs,
/// continues the window its lifetime saved, runs the input that waited for it and is named by the
/// checkpoint and by every later inspection.
#[nervix_primitives::test]
async fn a_new_keys_branch_that_waits_for_capacity_lets_its_processor_answer_inspections() {
    use nervix_models::StateInspectionBranchSelection as Selection;

    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    // A processor that never formed a lifecycle builds its first branch as lifetime 1.
    let stored = fixture
        .open_window(
            runtime.executor(),
            &OpenBranch {
                key: alpha.clone(),
                incarnation: 1,
                latency: 10,
            },
        )
        .await;
    runtime
        .inner
        .state_store
        .clone()
        .expect("the runtime has a state store")
        .persist_latest_snapshot(
            &fixture.window_placement(&runtime, &domain, &alpha),
            1,
            &stored,
        )
        .expect("the window state is stored");
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    let restored = processor.restored_lifecycle().await;
    assert_eq!(
        branch_lifetimes(&restored),
        Vec::new(),
        "a processor that never formed a lifecycle restores no branch"
    );

    let filled = HeldBulkMemory::hold(&executor);
    input
        .broadcast(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await
        .expect("the input queues");
    timeout(WAIT, async {
        while !filled.has_waiter() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the new branch's build waits for room in the full bulk memory class");
    assert_eq!(
        processor
            .inspected_branches(Selection::All)
            .await
            .expect("a processor whose new branch waits for capacity still names its branches"),
        Vec::new(),
        "the new branch is not installed while its build waits"
    );

    let (response, checkpoint) = oneshot::channel();
    processor
        .commands
        .send(ProcessorNodeCommand::Checkpoint {
            purpose: ProcessorCheckpointPurpose::OwnershipHandoff,
            response,
        })
        .await
        .expect("the processor takes its checkpoint");
    // The processor's commands hold one at a time, so a second command is taken only once the
    // processor took the checkpoint, which waits for the build.
    let (response, second_checkpoint) = oneshot::channel();
    timeout(
        WAIT,
        processor.commands.send(ProcessorNodeCommand::Checkpoint {
            purpose: ProcessorCheckpointPurpose::OwnershipHandoff,
            response,
        }),
    )
    .await
    .expect("the processor takes the checkpoint while its new branch waits")
    .expect("the processor takes its command");
    // Reads go on beside the build the checkpoint waits for.
    assert_eq!(
        processor
            .inspected_branches(Selection::All)
            .await
            .expect("a processor whose checkpoint waits for a build still names its branches"),
        Vec::new(),
        "the new branch is not installed while its build waits"
    );
    assert!(
        filled.has_waiter(),
        "the new branch still waits for a place while the checkpoint follows it"
    );

    filled.release();
    let checkpointed = timeout(WAIT, checkpoint)
        .await
        .expect("the checkpoint is answered once the new branch is built")
        .expect("the processor keeps the checkpoint's response")
        .expect("the processor checkpoints its branches");
    assert_eq!(
        branch_lifetimes(&checkpointed),
        vec![(alpha.clone(), 1)],
        "a checkpoint that followed the build names the branch it built"
    );
    timeout(WAIT, second_checkpoint)
        .await
        .expect("the command taken behind the checkpoint is answered after it")
        .expect("the processor keeps the second checkpoint's response")
        .expect("the processor checkpoints its branches again");
    assert_eq!(
        processor
            .inspected_branches(Selection::All)
            .await
            .expect("the processor names its branches"),
        vec![alpha.clone()],
        "an inspection after the build names the branch it built"
    );
    // A branch takes a checkpoint before input already queued for it, so the batch delivered as the
    // branch started shows in a later checkpoint.
    timeout(WAIT, async {
        loop {
            processor
                .checkpoint()
                .await
                .expect("the processor checkpoints its branches");
            if fixture
                .published_latencies(&runtime, &domain, &alpha, 1)
                .await
                == Some(vec![10, 20])
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the new branch continues its lifetime's window and runs the input that waited for it");
    processor.stop().await;
}

/// On a node that has just started, a window processor task restores its branches before the
/// domain's routing is published. Every branch its lifecycle checkpoint names keeps its lifetime,
/// so each keeps its open window, and later input continues those windows.
#[nervix_primitives::test]
async fn a_restarted_window_processor_resumes_every_open_window_before_its_domain_is_routed() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[
                OpenBranch {
                    key: alpha.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    // A node that has just started has not published its domain's routing yet.
    runtime.inner.domain_routings.remove(&domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());

    let restored = processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    assert_eq!(
        (restored.lsm, branch_lifetimes(&restored)),
        (5, vec![(alpha.clone(), 3), (beta.clone(), 4)]),
        "the restarted processor must resume the branch lifecycle its checkpoint holds"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &alpha, 3)
            .await,
        Some(vec![10]),
        "branch alpha must keep the window it had open"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &beta, 4)
            .await,
        Some(vec![100]),
        "branch beta must keep the window it had open"
    );

    let mut relay_schemas = HashMap::default();
    relay_schemas.insert(fixture.input_relay.clone(), fixture.input_schema.clone());
    runtime.inner.domain_routings.insert(
        domain.clone(),
        StdArc::new(ArcSwap::from_pointee(DomainRoutingSnapshot {
            relay_schemas,
            ..DomainRoutingSnapshot::default()
        })),
    );
    input
        .broadcast(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await
        .expect("the input batch is queued");
    let continued = processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    assert_eq!(
        branch_lifetimes(&continued),
        vec![(beta.clone(), 4), (alpha.clone(), 3)],
        "input for a restored branch continues its lifetime"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &alpha, 3)
            .await,
        Some(vec![10, 20]),
        "input for a restored branch continues the window it had open"
    );
    processor.stop().await;
}

/// A node that takes over from a lost owner holds the windows of both branches, and a list of
/// branches its partition recovered that names only acme. The unit ends beta and reports once that
/// the row its window held is lost. Acme continues the window it had open.
#[nervix_primitives::test]
async fn a_promoted_window_unit_ends_and_reports_the_branch_its_partitions_list_lacks() {
    let fixture = OpenWindowFixture::promoted();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[
                OpenBranch {
                    key: acme.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    schedule_parametrizer(&runtime, &domain);
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
        [(acme.clone().expect("acme is a concrete key"), 3)],
    );
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());

    processor.until_it_runs(&[(acme.clone(), 3)]).await;

    assert_eq!(
        window_counter(&runtime, "nervix_window_state_recoveries_total"),
        Some(1),
        "both windows came back from copies published while their branches ran"
    );
    assert_eq!(
        window_counter(&runtime, "nervix_window_lost_branches_total"),
        Some(1),
        "the branch the partition's list lacks is reported as lost"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &acme, 3)
            .await,
        Some(vec![10]),
        "the branch the list names keeps the window it had open"
    );
    processor.stop().await;
}

/// The partition's list can reach a node after the windows are back. Until it does, no branch ends
/// and nothing is reported. Then beta, which the list lacks, is reported as lost. Acme, which the
/// partition removes later by a decision of its own, is not.
#[nervix_primitives::test]
async fn a_promoted_window_unit_reports_lost_branches_once_its_partitions_list_arrives() {
    let fixture = OpenWindowFixture::promoted();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let acme_key = acme.clone().expect("acme is a concrete key");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[
                OpenBranch {
                    key: acme.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    schedule_parametrizer(&runtime, &domain);
    let partition = runtime.install_test_branch_partition_without_table(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
    );
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());

    processor
        .until_it_runs(&[(acme.clone(), 3), (beta.clone(), 4)])
        .await;
    assert_eq!(
        window_counter(&runtime, "nervix_window_lost_branches_total"),
        None,
        "a list the node does not know yet ends no branch"
    );

    partition.replace(3, [(acme_key.clone(), 3)]);
    processor.until_it_runs(&[(acme.clone(), 3)]).await;
    assert_eq!(
        window_counter(&runtime, "nervix_window_lost_branches_total"),
        Some(1),
        "the branch the arrived list lacks is reported as lost"
    );

    partition.publish(4, [(acme_key, 3, BranchDecisionKind::Remove)]);
    processor.until_it_runs(&[]).await;
    assert_eq!(
        window_counter(&runtime, "nervix_window_lost_branches_total"),
        Some(1),
        "a branch the partition removes by its own decision is not lost"
    );
    processor.stop().await;
}

/// A crash can leave the unit's own list naming a lifetime of acme that another one had replaced.
/// The partition's list names the present lifetime, so the unit ends the former one it brought back.
/// That one has no copy of the window, and the present one's copy stays for acme's next record, so
/// nothing counts as lost, although beta did continue from a running copy.
#[nervix_primitives::test]
async fn a_former_lifetime_that_held_no_window_is_not_reported_as_lost() {
    const REPLACED: u64 = 4;
    const PRESENT: u64 = 6;
    let fixture = OpenWindowFixture::promoted();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            6,
            &[
                OpenBranch {
                    key: acme.clone(),
                    incarnation: PRESENT,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 5,
                    latency: 100,
                },
            ],
        )
        .await;
    let mut former = Vec::with_capacity(2);
    for (key, incarnation) in [(&acme, REPLACED), (&beta, 5)] {
        former.push(BranchSnapshotEntry {
            key: key.clone(),
            last_ingestion: Timestamp::from_unix_nanos(1_000),
            incarnation,
        });
    }
    let stale = encode_branch_lru_snapshot(&former).expect("a current branch lifecycle encodes");
    let lifecycle = branch_lru_placement(&runtime, &domain, &fixture.template)
        .expect("the window processor's lifecycle is placed");
    runtime
        .inner
        .state_store
        .clone()
        .expect("the runtime has a state store")
        .persist_latest_snapshot(&lifecycle, 7, &stale)
        .expect("the stale branch lifecycle is stored");
    schedule_parametrizer(&runtime, &domain);
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
        [
            (acme.clone().expect("acme is a concrete key"), PRESENT),
            (beta.clone().expect("beta is a concrete key"), 5),
        ],
    );
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());

    processor.until_it_runs(&[(beta.clone(), 5)]).await;

    assert_eq!(
        window_counter(&runtime, "nervix_window_state_recoveries_total"),
        Some(1),
        "beta continued from a copy published while its branch ran"
    );
    assert_eq!(
        window_counter(&runtime, "nervix_window_lost_branches_total"),
        None,
        "a former lifetime without a copy of the window loses no row"
    );
    processor.stop().await;
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &acme, PRESENT)
            .await,
        Some(vec![10]),
        "the copy of acme's present lifetime stays for its next record"
    );
}

/// A key's claimant had acme's branch released, and the branch's partition then removed it. The
/// branch's task ended at its release, so this unit empties the window it kept for the claimant:
/// acme's row leaves the node's memory and its state store, and beta keeps its own.
#[nervix_primitives::test]
async fn a_released_window_branch_its_partition_removes_leaves_no_rows() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[
                OpenBranch {
                    key: acme.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    // Reading a window opens the state this node retains for its branch.
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &acme, 3)
            .await,
        Some(vec![10])
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &beta, 4)
            .await,
        Some(vec![100])
    );
    let released = fixture.window_placement(&runtime, &domain, &acme);
    let store = runtime
        .inner
        .state_store
        .clone()
        .expect("the runtime has a state store");
    let saved = store
        .latest_snapshot(&released)
        .expect("the store reads its own copy")
        .expect("acme's open window was saved");

    runtime.withdraw_released_branch_state(&released);

    assert!(
        !runtime
            .inner
            .replicated_window_processor_states
            .contains_key(&released),
        "the node keeps a removed branch's window in memory"
    );
    timeout(WAIT, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let left = store
                .latest_snapshot(&released)
                .expect("the store reads its own copy")
                .expect("a removed branch leaves an empty copy");
            if left.lsm > saved.lsm {
                return;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the empty copy follows the removal");
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &acme, 3)
            .await,
        None,
        "the state store keeps a removed branch's rows"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &beta, 4)
            .await,
        Some(vec![100]),
        "a branch that lives on keeps its window"
    );
}

/// A crash can leave a processor's branch list older than the windows its branches saved: acme's
/// present lifetime saved its open window, while the list still names the lifetime it replaced. The
/// processor restores that former lifetime, and leaves the present lifetime's row where it is, for
/// acme's present branch to continue from.
#[nervix_primitives::test]
async fn a_stale_branch_list_leaves_the_present_branchs_window_alone() {
    const REPLACED: u64 = 4;
    const PRESENT: u64 = 5;
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let acme = string_branch_key("tenant", "acme");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[OpenBranch {
                key: acme.clone(),
                incarnation: PRESENT,
                latency: 10,
            }],
        )
        .await;
    let stale = encode_branch_lru_snapshot(&[BranchSnapshotEntry {
        key: acme.clone(),
        last_ingestion: Timestamp::from_unix_nanos(1_000),
        incarnation: REPLACED,
    }])
    .expect("a current branch lifecycle encodes");
    let lifecycle = branch_lru_placement(&runtime, &domain, &fixture.template)
        .expect("the window processor's lifecycle is placed");
    runtime
        .inner
        .state_store
        .clone()
        .expect("the runtime has a state store")
        .persist_latest_snapshot(&lifecycle, 6, &stale)
        .expect("the stale branch lifecycle is stored");
    runtime.inner.domain_routings.remove(&domain);

    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    processor.stop().await;

    let replaced = fixture
        .published_latencies(&runtime, &domain, &acme, REPLACED)
        .await;
    let present = fixture
        .published_latencies(&runtime, &domain, &acme, PRESENT)
        .await;
    assert_eq!(
        (present, replaced),
        (Some(vec![10]), None),
        "the rows the present lifetime saved outlive a unit that restored the former one"
    );
}

/// A unit restored from a list of branches older than acme's present lifetime builds the present
/// branch again when acme's next record arrives, as for a key it has no branch for. The branch
/// continues the window its own lifetime saved rather than starting over.
#[nervix_primitives::test]
async fn a_branch_built_again_for_its_key_continues_the_window_its_lifetime_saved() {
    const PRESENT: u64 = 5;
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let acme = string_branch_key("tenant", "acme");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[OpenBranch {
                key: acme.clone(),
                incarnation: PRESENT,
                latency: 10,
            }],
        )
        .await;

    let branch = fixture
        .build_branch(
            &runtime,
            &domain,
            &acme,
            ProcessorBranchLifetime::Appeared,
            PRESENT,
        )
        .await;
    fixture
        .end_branch(
            &runtime,
            &domain,
            &acme,
            &branch,
            ProcessorBranchStopMode::Detach,
        )
        .await;

    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &acme, PRESENT)
            .await,
        Some(vec![10]),
        "the present branch started over instead of continuing the window it saved"
    );
}

/// A partition that lost its list of branches numbers them anew, so a branch built for a key
/// withdraws the window any other lifetime of the key saved, a later number included, and starts
/// empty.
#[nervix_primitives::test]
async fn a_branch_built_for_a_key_withdraws_the_window_another_lifetime_saved() {
    const RENUMBERED: u64 = 4;
    const ENDED: u64 = 7;
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let acme = string_branch_key("tenant", "acme");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[OpenBranch {
                key: acme.clone(),
                incarnation: ENDED,
                latency: 10,
            }],
        )
        .await;

    let branch = fixture
        .build_branch(
            &runtime,
            &domain,
            &acme,
            ProcessorBranchLifetime::Appeared,
            RENUMBERED,
        )
        .await;
    fixture
        .end_branch(
            &runtime,
            &domain,
            &acme,
            &branch,
            ProcessorBranchStopMode::Detach,
        )
        .await;

    let ended = fixture
        .published_latencies(&runtime, &domain, &acme, ENDED)
        .await;
    let created = fixture
        .published_latencies(&runtime, &domain, &acme, RENUMBERED)
        .await;
    assert_eq!(
        (created, ended),
        (Some(Vec::new()), None),
        "a created branch left the window of a lifetime that has ended"
    );
}

/// The partition removes the lifetime a stale list restored. Its removal leaves the window acme's
/// present lifetime saved, and the present branch continues from it.
#[nervix_primitives::test]
async fn removing_a_stale_lifetime_leaves_the_window_the_present_one_saved() {
    const REPLACED: u64 = 4;
    const PRESENT: u64 = 5;
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let acme = string_branch_key("tenant", "acme");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[OpenBranch {
                key: acme.clone(),
                incarnation: PRESENT,
                latency: 10,
            }],
        )
        .await;

    let stale = fixture
        .build_branch(
            &runtime,
            &domain,
            &acme,
            ProcessorBranchLifetime::Restored,
            REPLACED,
        )
        .await;
    fixture
        .end_branch(
            &runtime,
            &domain,
            &acme,
            &stale,
            ProcessorBranchStopMode::Evict,
        )
        .await;

    let replaced = fixture
        .published_latencies(&runtime, &domain, &acme, REPLACED)
        .await;
    let present = fixture
        .published_latencies(&runtime, &domain, &acme, PRESENT)
        .await;
    assert_eq!(
        (present, replaced),
        (Some(vec![10]), None),
        "the removal of the replaced lifetime cost the present one its window"
    );
}

/// A branch the partition removes takes its window with it: its last copy holds no row.
#[nervix_primitives::test]
async fn a_removed_branch_withdraws_the_window_it_saved() {
    const LIFETIME: u64 = 5;
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let acme = string_branch_key("tenant", "acme");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[OpenBranch {
                key: acme.clone(),
                incarnation: LIFETIME,
                latency: 10,
            }],
        )
        .await;

    let branch = fixture
        .build_branch(
            &runtime,
            &domain,
            &acme,
            ProcessorBranchLifetime::Restored,
            LIFETIME,
        )
        .await;
    fixture
        .end_branch(
            &runtime,
            &domain,
            &acme,
            &branch,
            ProcessorBranchStopMode::Evict,
        )
        .await;

    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &acme, LIFETIME)
            .await,
        Some(Vec::new()),
        "a removed branch's rows outlive it"
    );
}

/// The rows that rest in a window go with its branch. The node counts them when the partition
/// removed the branch, and not when only the branch's key left this unit for another partition,
/// which took the rows along.
#[nervix_primitives::test]
async fn the_rows_that_go_with_a_removed_branch_are_counted() {
    let mut fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    let mut branches = Vec::new();
    for (tenant, latency) in [("moved", 10), ("removed", 20)] {
        let key = string_branch_key("tenant", tenant);
        let placed = key.as_ref().expect("the fixture's branches have keys");
        let incarnation = partition
            .place(placed, Timestamp::from_unix_nanos(latency))
            .await;
        branches.push(OpenBranch {
            key,
            incarnation,
            latency,
        });
    }
    fixture
        .store_checkpoints(&runtime, &domain, 5, &branches)
        .await;

    let ends = [
        (3, BranchDecisionKind::Release, None),
        (4, BranchDecisionKind::Remove, Some(1)),
    ];
    for (branch, (version, decision, counted)) in branches.iter().zip(ends) {
        let task = fixture
            .build_branch(
                &runtime,
                &domain,
                &branch.key,
                ProcessorBranchLifetime::Restored,
                branch.incarnation,
            )
            .await;
        let key = branch
            .key
            .clone()
            .expect("the fixture's branches have keys");
        partition.publish(version, [(key, branch.incarnation, decision)]);
        fixture
            .end_branch(
                &runtime,
                &domain,
                &branch.key,
                &task,
                ProcessorBranchStopMode::Evict,
            )
            .await;
        assert_eq!(
            window_counter(&runtime, "nervix_window_dropped_rows_total"),
            counted,
            "after the end of {:?}",
            branch.key
        );
    }
}

/// A draining branch starts no result of its own, so a window it has open stays open at its time.
/// The branch lives again when its partition gets another owner, and the window closes then without
/// waiting for input.
#[nervix_primitives::test]
async fn a_window_closes_by_time_once_its_draining_branch_lives_again() {
    let mut fixture = OpenWindowFixture::new();
    fixture.close_by_time(Duration::from_millis(1));
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    let _output = fixture.start_output(&runtime, &domain);
    let key = string_branch_key("tenant", "acme");
    let acme = key.clone().expect("the fixture's branch has a key");
    let incarnation = partition.place(&acme, Timestamp::from_unix_nanos(10)).await;
    let branch = OpenBranch {
        key,
        incarnation,
        latency: 10,
    };
    fixture
        .store_checkpoints(&runtime, &domain, 5, std::slice::from_ref(&branch))
        .await;
    partition.publish(2, [(acme.clone(), incarnation, BranchDecisionKind::Drain)]);
    let work = runtime
        .branch_work(&domain, &named("by_tenant"), &acme, incarnation)
        .expect("the node counts the branch its partition holds");
    let task = fixture
        .build_branch(
            &runtime,
            &domain,
            &branch.key,
            ProcessorBranchLifetime::Restored,
            incarnation,
        )
        .await;
    sleep(Duration::from_millis(200)).await;
    assert_eq!(
        work.read().taken,
        0,
        "the window's time passed long ago, and the draining branch made nothing of its row"
    );

    partition.replace(3, [(acme, incarnation)]);
    timeout(WAIT, async {
        while work.read().taken == 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the window closes once its branch lives again");
    fixture
        .end_branch(
            &runtime,
            &domain,
            &branch.key,
            &task,
            ProcessorBranchStopMode::Evict,
        )
        .await;
}

/// A processor whose restore is waiting refuses to checkpoint or reset its unrestored branches
/// while its input stays queued. It resumes the open windows before processing the waiting input.
#[nervix_primitives::test]
async fn a_failed_restore_holds_the_processor_until_a_later_attempt_installs_every_branch() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let output = fixture.start_output(&runtime, &domain);
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[
                OpenBranch {
                    key: alpha.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    let filled = HeldBulkMemory::hold(&executor);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    // The pending restore leaves this input in the relay while lifecycle commands answer.
    let (acks, completion) = AckSet::root();
    input
        .broadcast(fixture.input_batch(&alpha, 20, acks))
        .await
        .expect("the input batch is queued");

    let refused = processor.checkpoint().await.expect_err(
        "a processor that has not restored its branches has no lifecycle to checkpoint",
    );
    assert!(
        matches!(
            refused.current_context(),
            OwnershipHandoffError::BranchesUnrestored { kind, identifier }
                if *kind == ModelKind::WindowProcessor && identifier == &fixture.processor
        ),
        "the checkpoint names the unrestored processor, found {refused:?}"
    );
    assert_eq!(
        input.len(),
        1,
        "a refused checkpoint keeps the input queued"
    );
    let request =
        CommandExecutionReference::parse("reset-open-windows").expect("the reference is valid");
    let prepare = processor
        .reset_command(|response| ProcessorNodeCommand::PrepareWasmStateReset {
            preparation: WasmStateResetPreparation {
                request: request.clone(),
                scope: WasmStateResetScope::AllBranches,
                branch_key: None,
                published: false,
                reason: WasmStateResetReason::Operator,
            },
            response,
        })
        .await;
    let apply = processor
        .reset_command(|response| ProcessorNodeCommand::ApplyWasmStateReset {
            reset: nervix_models::WasmStateReset::publishing(
                request.clone(),
                WasmStateResetScope::AllBranches,
                WasmStateResetReason::Operator,
            ),
            response,
        })
        .await;
    for refusal in [prepare, apply] {
        let refusal = refusal.expect_err("an unrestored processor cannot reset branch state");
        assert!(
            matches!(
                refusal.current_context(),
                WasmStateResetRuntimeError::BranchesUnrestored { processor }
                    if processor == &fixture.processor
            ),
            "the reset names the unrestored processor, found {refusal:?}"
        );
    }
    assert_eq!(input.len(), 1, "a refused reset keeps the input queued");

    filled.release();
    let restored = processor.restored_lifecycle().await;
    assert_eq!(
        (restored.lsm, branch_lifetimes(&restored)),
        (6, vec![(beta.clone(), 4), (alpha.clone(), 3)]),
        "the queued input advances the lifecycle while preserving both branch incarnations"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &alpha, 3)
            .await,
        Some(vec![10, 20]),
        "branch alpha adds the queued row to the window it had open"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &beta, 4)
            .await,
        Some(vec![100]),
        "branch beta keeps the window it had open"
    );
    input
        .broadcast(fixture.input_batch(&alpha, 30, AckSet::empty()))
        .await
        .expect("the next row fills the original window");
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    processor.stop().await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture's output relay owner stops");
}

/// A restore that finds the bulk memory class full waits for room there instead of being refused.
/// While it waits, its processor still answers every command as one that has not restored its
/// branches: it refuses to checkpoint them or to name them for an inspection. The first room that
/// frees goes to the waiting restore, which installs every branch with the window it had open at
/// once, without a later attempt.
#[nervix_primitives::test]
async fn a_restore_that_finds_the_bulk_class_full_waits_for_a_place_while_its_processor_answers() {
    use nervix_models::StateInspectionBranchSelection as Selection;

    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[
                OpenBranch {
                    key: alpha.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    let filled = HeldBulkMemory::hold(&executor);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());

    let refused = processor
        .checkpoint()
        .await
        .expect_err("a processor whose restore waits has no lifecycle to checkpoint");
    assert!(
        matches!(
            refused.current_context(),
            OwnershipHandoffError::BranchesUnrestored { kind, identifier }
                if *kind == ModelKind::WindowProcessor && identifier == &fixture.processor
        ),
        "the checkpoint names the unrestored processor, found {refused:?}"
    );
    let inspection = processor
        .inspected_branches(Selection::All)
        .await
        .expect_err("a processor whose restore waits names none of its branches");
    assert!(
        matches!(
            inspection.current_context(),
            BranchStateReadError::Unrestored
        ),
        "the selection is refused as unrestored, found {inspection:?}"
    );
    assert!(
        filled.has_waiter(),
        "the restore waits for a place in the full bulk class"
    );

    filled.release();
    let restored = processor
        .checkpoint()
        .await
        .expect("the waiting restore takes the place that frees and installs every branch");
    assert_eq!(
        (restored.lsm, branch_lifetimes(&restored)),
        (5, vec![(alpha.clone(), 3), (beta.clone(), 4)]),
        "the restore resumes every branch under its lifetime"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &alpha, 3)
            .await,
        Some(vec![10]),
        "branch alpha keeps the window it had open"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &beta, 4)
            .await,
        Some(vec![100]),
        "branch beta keeps the window it had open"
    );
    processor.stop().await;
}

/// A processor stopped while its restore waits for a place in the full bulk class ends at once: the
/// stop ends the wait, and the branches it never restored stay in its lifecycle checkpoint for the
/// next task.
#[nervix_primitives::test]
async fn a_processor_stopped_while_its_restore_waits_for_a_place_ends_at_once() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[OpenBranch {
                key: alpha.clone(),
                incarnation: 3,
                latency: 10,
            }],
        )
        .await;
    let filled = HeldBulkMemory::hold(&executor);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let waiting = fixture.start(&runtime, &domain, &input, Vec::new());
    let refused = waiting
        .checkpoint()
        .await
        .expect_err("the restore still waits for a place");
    assert!(
        matches!(
            refused.current_context(),
            OwnershipHandoffError::BranchesUnrestored { .. }
        ),
        "a processor whose restore waits answers as unrestored, found {refused:?}"
    );

    waiting.stop().await;
    filled.release();
    let successor = fixture.start(&runtime, &domain, &input, Vec::new());
    let restored = successor
        .checkpoint()
        .await
        .expect("the next task restores the branches the stopped one never installed");
    assert_eq!(
        (restored.lsm, branch_lifetimes(&restored)),
        (5, vec![(alpha.clone(), 3)]),
        "the lifecycle checkpoint still names the branch the stopped task never restored"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &alpha, 3)
            .await,
        Some(vec![10]),
        "the next task keeps the window branch alpha had open"
    );
    successor.stop().await;
}

/// A processor whose restore is pending when its task is replaced hands the branches it has not
/// restored to its successor: the handed-over ones with the input they still hold, and nothing in
/// place of a lifecycle it never read, which its successor restores in its place.
#[nervix_primitives::test]
async fn a_replaced_processor_hands_over_the_branches_it_has_not_restored() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[
                OpenBranch {
                    key: alpha.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    let filled = HeldBulkMemory::hold(&executor);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));

    let restoring = fixture.start(&runtime, &domain, &input, Vec::new());
    assert!(
        restoring.handoff().await.is_empty(),
        "a processor that never read its lifecycle hands over no branch"
    );

    let handed_over = vec![
        ProcessorBranchHandoff {
            key: alpha.clone(),
            restored_at: Timestamp::from_unix_nanos(2_000),
            incarnation: 3,
            pending_materialized: VecDeque::new(),
        },
        ProcessorBranchHandoff {
            key: beta.clone(),
            restored_at: Timestamp::from_unix_nanos(2_000),
            incarnation: 4,
            pending_materialized: VecDeque::new(),
        },
    ];
    let resuming = fixture.start(&runtime, &domain, &input, handed_over);
    let passed_on = resuming.handoff().await;
    let mut passed_on_lifetimes = Vec::with_capacity(passed_on.len());
    for handoff in &passed_on {
        passed_on_lifetimes.push((handoff.key.clone(), handoff.incarnation));
    }
    assert_eq!(
        passed_on_lifetimes,
        vec![(alpha.clone(), 3), (beta.clone(), 4)],
        "a processor passes the branches handed to it on unrestored"
    );

    filled.release();
    let successor = fixture.start(&runtime, &domain, &input, passed_on);
    let restored = successor.restored_lifecycle().await;
    assert_eq!(
        (restored.lsm, branch_lifetimes(&restored)),
        (5, vec![(alpha.clone(), 3), (beta.clone(), 4)]),
        "the successor resumes every handed-over branch under its lifetime"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &alpha, 3)
            .await,
        Some(vec![10]),
        "the successor keeps the window branch alpha had open"
    );
    successor.stop().await;
}

#[nervix_primitives::test]
async fn a_schema_change_carries_the_lifecycle_when_the_outgoing_restore_is_still_pending() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let key = string_branch_key("tenant", "alpha");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[OpenBranch {
                key: key.clone(),
                incarnation: 3,
                latency: 10,
            }],
        )
        .await;
    let filled = HeldBulkMemory::hold(&executor);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let outgoing = fixture.start(&runtime, &domain, &input, Vec::new());
    let refused = outgoing
        .checkpoint()
        .await
        .expect_err("the outgoing task still waits to restore");
    assert!(matches!(
        refused.current_context(),
        OwnershipHandoffError::BranchesUnrestored { .. }
    ));

    let unit = branch_lru_placement(&runtime, &domain, &fixture.template)
        .expect("the outgoing lifecycle is placed")
        .unit_ref();
    let slot = runtime.state_assignment_for_unit(&unit);
    let mut replacement = (*slot.load_full().expect("the unit is assigned")).clone();
    replacement.identity.schema_fingerprint =
        nervix_models::SchemaFingerprint::from_digest([42; 32]);
    runtime.publish_unit_state_assignment(unit, replacement);
    assert!(outgoing.handoff().await.is_empty());

    filled.release();
    let successor = fixture.start(&runtime, &domain, &input, Vec::new());
    let restored = successor.restored_lifecycle().await;
    assert_eq!(
        (restored.lsm, branch_lifetimes(&restored)),
        (5, vec![(key, 3)])
    );
    successor.stop().await;
}

/// A handover gives the old processor time to restore its branch lifetimes and process queued
/// input. The successor then opens the windows left by that work.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_handoff_during_restore_processes_queued_input_in_the_restored_branches() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let output = fixture.start_output(&runtime, &domain);
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[
                OpenBranch {
                    key: alpha.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    let filled = HeldBulkMemory::hold(&executor);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let previous = fixture.start(&runtime, &domain, &input, Vec::new());
    let error = previous
        .checkpoint()
        .await
        .expect_err("the held bulk memory holds the restore");
    assert!(matches!(
        error.current_context(),
        OwnershipHandoffError::BranchesUnrestored { .. }
    ));

    let (ack, completion) = AckSet::root();
    input
        .broadcast(fixture.input_batch(&alpha, 20, ack))
        .await
        .expect("the acknowledged record reaches the waiting task's input");
    input
        .broadcast(fixture.input_batch(&beta, 200, AckSet::empty()))
        .await
        .expect("the unacknowledged record reaches the waiting task's input");
    input
        .broadcast(fixture.input_batch(&alpha, 30, AckSet::empty()))
        .await
        .expect("the third alpha row reaches the waiting task's input");
    assert_eq!(
        input.len(),
        3,
        "all three batches wait on the restoring task"
    );

    let faults = &runtime.inner.fault_injection;
    let processor = fixture.template.owner.node.in_domain(&domain);
    faults.observe_processor_restore_input_drain(processor.clone());
    let handoff = nervix_primitives::task::spawn(previous.handoff());
    timeout(
        WAIT,
        faults.wait_for_processor_restore_input_drain(&processor),
    )
    .await
    .expect("the handover reaches the queued input while the restore waits");
    assert_eq!(input.len(), 3, "the handover leaves the batches queued");
    filled.release();
    let handoff = timeout(WAIT, handoff)
        .await
        .expect("the handover finishes")
        .expect("the handover task joins");
    let successor = fixture.start(&runtime, &domain, &input, handoff);
    successor.restored_lifecycle().await;
    assert_eq!(
        ack_outcome(completion).await,
        AckOutcome::Ack,
        "the handover processes the acknowledged record once its branch has restored"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &alpha, 3)
            .await,
        Some(Vec::new()),
        "the two queued alpha records fill its original window exactly once"
    );
    assert_eq!(
        fixture
            .published_latencies(&runtime, &domain, &beta, 4)
            .await,
        Some(vec![100, 200]),
        "the unacknowledged record reaches the original beta window once"
    );
    successor.stop().await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture's output relay owner stops");
}

/// Handed-over branches resume only under the lifecycle they belong to. Without that lifecycle,
/// or when a branch began after the lifecycle revision this node holds, the restore installs
/// nothing and keeps every handed-over branch for a later attempt.
#[nervix_primitives::test]
async fn handed_over_branches_resume_only_under_the_lifecycle_they_belong_to() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    let mut instances = ProcessorBranches::new();
    let mut last_persisted_lru_lsm = 0;
    let handoff = || ProcessorBranchHandoff {
        key: alpha.clone(),
        restored_at: Timestamp::from_unix_nanos(2_000),
        incarnation: 6,
        pending_materialized: VecDeque::new(),
    };

    let mut without_lifecycle = PendingProcessorBranchRestore::new(
        vec![handoff()],
        nervix_models::DataPlaneSettings::default(),
        nervix_connector::RetryBackoffSettings::default(),
    );
    let unavailable = attempt_once(
        &mut without_lifecycle,
        &context,
        &fixture.template,
        &mut instances,
        &mut last_persisted_lru_lsm,
    )
    .await
    .expect_err("handed-over branches need the lifecycle they belong to");
    assert!(matches!(
        unavailable.current_context(),
        ProcessorBranchTaskError::HandedOffLifecycleUnavailable
    ));
    assert!(
        without_lifecycle.retry_at() > Instant::now(),
        "a failed attempt waits for its backoff"
    );
    assert_eq!(without_lifecycle.into_handoffs().len(), 1);

    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[OpenBranch {
                key: alpha.clone(),
                incarnation: 3,
                latency: 10,
            }],
        )
        .await;
    let mut after_lifecycle = PendingProcessorBranchRestore::new(
        vec![handoff()],
        nervix_models::DataPlaneSettings::default(),
        nervix_connector::RetryBackoffSettings::default(),
    );
    let after = attempt_once(
        &mut after_lifecycle,
        &context,
        &fixture.template,
        &mut instances,
        &mut last_persisted_lru_lsm,
    )
    .await
    .expect_err("a branch cannot resume a lifetime its lifecycle has not reached");
    assert!(matches!(
        after.current_context(),
        ProcessorBranchTaskError::HandedOffLifetimeAfterLifecycle {
            branch,
            incarnation: 6,
            lsm: 5,
        } if *branch == BranchScope::from(&alpha)
    ));
    let kept = after_lifecycle.into_handoffs();
    assert_eq!(
        kept.len(),
        1,
        "a failed attempt keeps every handed-over branch"
    );
    assert_eq!(kept[0].incarnation, 6);
    assert!(
        instances.states().is_empty() && instances.version() == 0 && last_persisted_lru_lsm == 0,
        "a failed attempt installs nothing"
    );
}

/// A processor whose lifecycle checkpoint names no branch, because every branch it had was removed,
/// restores at once: the attempt has nothing to build or wait for, installs nothing, and takes the
/// lifecycle's revision so that the task does not write the same lifecycle again.
#[nervix_primitives::test]
async fn a_lifecycle_that_names_no_branch_restores_at_once_and_installs_nothing() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    fixture.store_checkpoints(&runtime, &domain, 4, &[]).await;
    let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    let mut instances = ProcessorBranches::new();
    let mut last_persisted_lru_lsm = 0;
    let mut restore = PendingProcessorBranchRestore::new(
        Vec::new(),
        nervix_models::DataPlaneSettings::default(),
        nervix_connector::RetryBackoffSettings::default(),
    );

    let mut attempt = restore.begin(&context, &fixture.template);
    let progress = attempt.run_until_waiting().await;
    assert!(
        matches!(progress, AttemptProgress::Ended),
        "a lifecycle that names no branch has nothing to build"
    );
    restore
        .finish(
            attempt,
            &context,
            &fixture.template,
            &mut instances,
            &mut last_persisted_lru_lsm,
        )
        .expect("a lifecycle that names no branch restores");

    assert!(instances.states().is_empty(), "no branch is installed");
    assert_eq!(instances.version(), 4);
    assert_eq!(
        last_persisted_lru_lsm, 4,
        "the task does not write the lifecycle it restored again"
    );
}

/// The branches a pending restore has not installed hold rows no branch task can copy yet, so the
/// processor refuses to name the branches any inspection reads, selecting none of them, rather than
/// answering with fewer branches than its lifecycle names. Once a later attempt installs every
/// branch, it names them in canonical order and exactly the branch a read selects.
#[nervix_primitives::test]
async fn a_processor_restoring_its_branches_refuses_to_name_the_branches_an_inspection_reads() {
    use nervix_models::StateInspectionBranchSelection as Selection;

    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    let beta_fingerprint = beta
        .as_ref()
        .expect("a string branch key is concrete")
        .fingerprint();
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[
                OpenBranch {
                    key: alpha.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    let filled = HeldBulkMemory::hold(&executor);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());

    for selection in [
        Selection::All,
        Selection::Unparametrized,
        Selection::Branch(beta_fingerprint),
    ] {
        let refusal = processor
            .inspected_branches(selection)
            .await
            .expect_err("a processor that has not restored its branches names none of them");
        assert!(
            matches!(refusal.current_context(), BranchStateReadError::Unrestored),
            "the selection is refused as unrestored, found {refusal:?}"
        );
    }

    filled.release();
    let restored = processor.restored_lifecycle().await;
    assert_eq!(
        branch_lifetimes(&restored),
        vec![(alpha.clone(), 3), (beta.clone(), 4)],
        "the later attempt installs every branch its lifecycle names"
    );
    assert_eq!(
        processor
            .inspected_branches(Selection::All)
            .await
            .expect("a restored processor names its branches"),
        vec![alpha.clone(), beta.clone()],
        "a read of all branches names every restored branch in canonical order"
    );
    assert_eq!(
        processor
            .inspected_branches(Selection::Branch(beta_fingerprint))
            .await
            .expect("a restored processor names the branch a read selects"),
        vec![beta.clone()],
        "a read of one branch names exactly that branch"
    );
    assert_eq!(
        processor
            .inspected_branches(Selection::Unparametrized)
            .await
            .expect("a restored processor answers a read of its unparametrized state"),
        Vec::<Option<BranchKey>>::new(),
        "a parametrized processor holds no unparametrized state"
    );
    processor.stop().await;
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_claim_settlement_tests.rs"]
mod claim_settlement;
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_unit_steps_loop_tests.rs"]
mod unit_steps;

/// Give the fixture's processor, which runs on `node-1`, the replicas `replicas`.
fn assign_replicas(
    fixture: &OpenWindowFixture,
    runtime: &Runtime,
    domain: &DomainName,
    replicas: BTreeSet<ClusterNodeName>,
) {
    let local = named::<ClusterNodeName>("node-1");
    runtime.publish_state_assignment(
        DomainNodeRef::node_in(
            domain.clone(),
            ModelKind::WindowProcessor,
            fixture.processor.clone(),
        ),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                inferencer_model: None,
                wasm_state_generations: None,
            },
            checkpoint_owners: Some(CheckpointOwners {
                primary: Some(local.clone()),
                executors: BTreeSet::from([local]),
                replicas,
            }),
        },
    );
}

/// Parametrize the fixture's window processor by `by_tenant`, whose one partition this node owns,
/// as a committed schedule running both on this node does. A processor of a parametrizer offers its
/// new branches from its unit's loop, while an unparametrized one offers its one branch as it
/// appears. The test places each branch in the partition before the branch's first row, as the
/// entry point that computes a record's key places it.
fn parametrize(
    fixture: &mut OpenWindowFixture,
    runtime: &Runtime,
    domain: &DomainName,
) -> TestBranchPartition {
    let parametrizer = named::<ParametrizerName>("by_tenant");
    fixture.template.parametrizer = Some(parametrizer.clone());
    install_test_domain_execution(
        runtime,
        domain,
        vec![scheduled_model(nervix_models::Model::Parametrizer(
            nervix_models::CreateParametrizer {
                labels: Default::default(),
                name: parametrizer.clone(),
                schema: named("tenant_key"),
                ttl: "1h".to_string(),
                partitions: nervix_models::ParametrizerPartitions::ONE,
                max_branches: std::num::NonZeroU64::new(64).expect("64 is positive"),
            },
        ))],
        DomainRoutingSnapshot::default(),
    );
    runtime.install_test_owned_branch_partition(
        domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-1"),
    )
}

/// Place `branch` in the partition `partition` holds, as the entry point does for its first row.
async fn place(partition: &TestBranchPartition, branch: &Option<BranchKey>, millis: i64) {
    let key = branch.as_ref().expect("the fixture's branches have keys");
    partition
        .place(key, Timestamp::from_unix_nanos(millis * 1_000_000))
        .await;
}

/// The branches a lifecycle names.
fn lifecycle_branches(payload: &[u8]) -> BTreeSet<String> {
    decode_branch_lru_snapshot(payload)
        .expect("the lifecycle decodes")
        .into_iter()
        .map(|entry| {
            let key = entry.key.expect("the fixture's branches have keys");
            key.as_str().to_string()
        })
        .collect()
}

/// The branches named by the lifecycle the processor last offered its replicas, or nothing before
/// it offered one.
fn offered_branches(
    fixture: &OpenWindowFixture,
    runtime: &Runtime,
    domain: &DomainName,
) -> Option<BTreeSet<String>> {
    let placement = branch_lru_placement(runtime, domain, &fixture.template)
        .expect("the window processor's lifecycle is placed");
    let offered = runtime.branch_lifecycle(&placement)?.latest()?;
    Some(lifecycle_branches(&offered.snapshot().payload))
}

/// The branches named by the lifecycle the processor last stored, or nothing before it stored one.
fn stored_branches(
    fixture: &OpenWindowFixture,
    runtime: &Runtime,
    domain: &DomainName,
) -> Option<BTreeSet<String>> {
    let placement = branch_lru_placement(runtime, domain, &fixture.template)
        .expect("the window processor's lifecycle is placed");
    let stored = runtime
        .stored_runtime_state_snapshot(&placement)
        .expect("the state store reads the lifecycle")?;
    Some(lifecycle_branches(&stored.payload))
}

/// Wait until the lifecycle the processor offered names each of `branches`.
async fn until_offered(
    fixture: &OpenWindowFixture,
    runtime: &Runtime,
    domain: &DomainName,
    branches: &[&Option<BranchKey>],
) {
    let expected: BTreeSet<String> = branches
        .iter()
        .map(|branch| {
            let key = branch.as_ref().expect("the fixture's branches have keys");
            key.as_str().to_string()
        })
        .collect();
    timeout(WAIT, async {
        while offered_branches(fixture, runtime, domain).as_ref() != Some(&expected) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the processor offers the lifecycle that names its new branches before its snapshot");
    // The fixture's lifecycle snapshot comes a minute after the processor starts, so only the
    // offer stored this lifecycle.
    assert_eq!(
        stored_branches(fixture, runtime, domain),
        Some(expected),
        "the processor stores each lifecycle before it offers it"
    );
}

/// A replica installs a branch's state only once a lifecycle names the branch. The processor stores
/// and offers one as its first branch appears, long before its lifecycle snapshot, and the branches
/// that appear within a publication interval of that offer share the next one.
#[nervix_primitives::test]
async fn a_processor_offers_its_new_branches_at_most_once_every_publication_interval() {
    let mut fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    assign_replicas(
        &fixture,
        &runtime,
        &domain,
        BTreeSet::from([named::<ClusterNodeName>("node-2")]),
    );
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let gamma = string_branch_key("tenant", "gamma");

    // The first offer comes after this instant, so the second comes no sooner than one interval
    // after it, however slowly this test observes either.
    let before_the_first_offer = Instant::now();
    place(&partition, &acme, 1).await;
    input
        .broadcast(fixture.input_batch(&acme, 10, AckSet::empty()))
        .await
        .expect("the first branch's row queues");
    until_offered(&fixture, &runtime, &domain, &[&acme]).await;
    for (branch, latency) in [(&beta, 20), (&gamma, 30)] {
        place(&partition, branch, latency).await;
        input
            .broadcast(fixture.input_batch(branch, latency, AckSet::empty()))
            .await
            .expect("a later branch's row queues");
    }
    until_offered(&fixture, &runtime, &domain, &[&acme, &beta, &gamma]).await;
    assert!(
        before_the_first_offer.elapsed() >= *runtime.inner.state_publication_interval.value(),
        "the later branches were offered within an interval of the first offer"
    );

    processor.stop().await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}

/// A processor without a replica forms no lifecycle for its new branches. Once an assignment gives
/// it a replica, it offers the lifecycle that names the branches that appeared before.
#[nervix_primitives::test]
async fn a_processor_offers_its_branches_once_an_assignment_gives_it_a_replica() {
    let mut fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    assign_replicas(&fixture, &runtime, &domain, BTreeSet::new());
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    let acme = string_branch_key("tenant", "acme");
    place(&partition, &acme, 1).await;
    let (acks, completion) = AckSet::root();
    input
        .broadcast(fixture.input_batch(&acme, 10, acks))
        .await
        .expect("the branch's row queues");
    // A window confirms a row as it admits it, so the branch exists once the row is confirmed.
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    assert_eq!(
        offered_branches(&fixture, &runtime, &domain),
        None,
        "a processor without a replica has nobody to offer its lifecycle to"
    );

    assign_replicas(
        &fixture,
        &runtime,
        &domain,
        BTreeSet::from([named::<ClusterNodeName>("node-2")]),
    );
    until_offered(&fixture, &runtime, &domain, &[&acme]).await;

    processor.stop().await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}
