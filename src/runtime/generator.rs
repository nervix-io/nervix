//! Branch-local generator execution.
//!
//! Layer: data plane.
//! - **Owns.** Generator task cadence, materialized-state projection and route output.
//! - **Depends on.** Validated generator plans, bound domain clocks and Arrow construction.
//! - **Must not know.** Plexus parsing, connector transports or placement selection.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "generator installation binds its materialized branch and retained processing \
                  task"
    )
)]

use error_stack::{Report, ResultExt as _};
use nervix_primitives::sync::CancellationToken;

mod parts;

use parts::GeneratorParts;

use super::{materialized_read::MaterializedGenerationReadCache, relay_sending::Sending, *};

/// Every way a generator fails to start on this node, or its task fails to prepare or run one
/// route for its branch. A failure to start reports its step beneath
/// [`GeneratorError::Start`], which names the generator and its domain.
#[derive(Debug, thiserror::Error)]
pub(crate) enum GeneratorError {
    #[error("failed to start generator '{generator}' in domain '{domain}'")]
    Start {
        domain: DomainName,
        generator: GeneratorName,
    },
    #[error("output relay '{relay}' is not instantiated on this node")]
    MissingOutputRelay { relay: RelayName },
    #[error("could not bind the generator's cadence")]
    Cadence,
    #[error("the flush policy of output relay '{relay}' is invalid")]
    FlushPolicy { relay: RelayName },
    #[error("source relay '{relay}' has no dispatch gate on this node")]
    MissingSourceGate { relay: RelayName },
    #[error("failed to project the generator context")]
    ProjectContext,
    #[error("failed to read generator materialized field '{field}'")]
    MaterializedField { field: String },
    #[error("failed to project the generator route input")]
    ProjectRouteInput,
    #[error("GENERATOR execution failed")]
    Execution,
    #[error("GENERATOR produced {rows} rows for a single input key")]
    RowCount { rows: usize },
    #[error("failed to build the GENERATOR output row")]
    OutputRow,
}

#[derive(Clone)]
pub(super) struct GeneratorTaskSpec {
    pub(super) name: GeneratorName,
    pub(super) unit: Unit,
    pub(super) each: nervix_models::DomainClockPeriod,
    pub(super) source_relay: RelayName,
    pub(super) source_parametrization: ResolvedParametrization,
    pub(super) context_projection: GeneratorContextProjection,
    pub(super) routes: Vec<GeneratorTaskRouteSpec>,
}

impl GeneratorTaskSpec {
    pub(super) fn new(
        plan: &GeneratorExecutionPlan,
        unit: Unit,
        routes: Vec<GeneratorTaskRouteSpec>,
    ) -> Self {
        let source_relay = plan.source_relay.clone();
        let source_schema = &plan.source_schema;
        let source_parametrization = plan.source_parametrization.clone();
        let source_branch_schema = RuntimeVmSchema::from_parametrization(&source_parametrization);
        let context_projection = GeneratorContextProjection::new(
            &source_relay,
            source_schema.arrow_schema().as_ref(),
            source_branch_schema
                .as_ref()
                .map(|schema| schema.schema.as_ref()),
        );
        Self {
            name: plan.name.clone(),
            unit,
            each: plan.each,
            source_relay,
            source_parametrization,
            context_projection,
            routes,
        }
    }

    pub(super) fn bind(
        domain: &DomainName,
        plan: &GeneratorExecutionPlan,
        unit: Unit,
        services: &HashMap<RelayName, Arc<RelayBoundaryServices>>,
        udfs: &UdfExecutor,
        vm_settings: nervix_vm::VmSettings,
    ) -> error_stack::Result<Self, GeneratorError> {
        let start = || GeneratorError::Start {
            domain: domain.clone(),
            generator: plan.name.clone(),
        };
        let source_branch_schema =
            RuntimeVmSchema::from_parametrization(&plan.source_parametrization);
        let mut routes = Vec::with_capacity(plan.routes.len());
        for route in &plan.routes {
            let Some(output_services) = services.get(&route.relay).cloned() else {
                let error = Report::new(GeneratorError::MissingOutputRelay {
                    relay: route.relay.clone(),
                });
                return Err(error.change_context(start()));
            };
            let program = compile_generator_set_program(
                &plan.name,
                &plan.source_relay,
                route,
                GeneratorSetProgramSchemas {
                    output: RuntimeVmSchema {
                        schema: route.output_schema.arrow_schema(),
                        sensitivity: route.output_schema.vm_sensitivity(),
                    },
                    source: RuntimeVmSchema {
                        schema: plan.source_schema.arrow_schema(),
                        sensitivity: plan.source_schema.vm_sensitivity(),
                    },
                    branch: source_branch_schema.clone(),
                },
                Some(udfs),
                vm_settings,
            )
            .change_context_lazy(start)?;
            routes.push(GeneratorTaskRouteSpec::new(route, program, output_services));
        }
        Ok(Self::new(plan, unit, routes))
    }
}

#[derive(Clone)]
pub(super) struct GeneratorContextProjection {
    pub(super) source_namespace: String,
    pub(super) schema: StdArc<arrow_schema::Schema>,
}

impl GeneratorContextProjection {
    pub(super) fn new(
        source_relay: &RelayName,
        source_schema: &arrow_schema::Schema,
        branch_schema: Option<&arrow_schema::Schema>,
    ) -> Self {
        let source_namespace = format!("relay_state.{}", source_relay.as_str());
        let mut fields = source_schema
            .fields()
            .iter()
            .map(|field| {
                StdArc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_name(format!("{source_namespace}.{}", field.name())),
                )
            })
            .collect::<Vec<_>>();
        if let Some(branch_schema) = branch_schema {
            fields.extend(branch_schema.fields().iter().map(|field| {
                StdArc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_name(format!("branch.{}", field.name())),
                )
            }));
        }
        Self {
            source_namespace,
            schema: StdArc::new(arrow_schema::Schema::new(fields)),
        }
    }

    pub(super) fn project(
        &self,
        source: &RuntimeRecordBatch,
        branch_key: &Option<BranchKey>,
    ) -> error_stack::Result<RuntimeRecordBatch, GeneratorError> {
        let namespace_batches = [(self.source_namespace.as_str(), source)];
        let strict_namespaces = [self.source_namespace.as_str()];
        let side_inputs = HashMap::default();
        let lookup_columns = HashMap::default();
        let input = project_vm_input_batch(
            &self.schema,
            &VmInputProjectionSources {
                carrier: source,
                namespace_batches: &namespace_batches,
                strict_namespaces: &strict_namespaces,
                keys: std::slice::from_ref(branch_key),
                side_inputs: &side_inputs,
                ingest_metadata: None,
                lookup_columns: &lookup_columns,
                uninitialized: None,
            },
            None,
        )
        .change_context(GeneratorError::ProjectContext)?;
        vm_typed_batch_to_runtime_batch(&input).change_context(GeneratorError::ProjectContext)
    }

    pub(super) fn materialized_state_snapshot(
        &self,
        source: &RuntimeRecordBatch,
    ) -> error_stack::Result<HashMap<String, RuntimeValue>, GeneratorError> {
        let schema = source.schema();
        let mut snapshot = HashMap::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let value = source.value(0, field.name()).change_context_lazy(|| {
                GeneratorError::MaterializedField {
                    field: field.name().clone(),
                }
            })?;
            if let Some(value) = value {
                snapshot.insert(format!("{}.{}", self.source_namespace, field.name()), value);
            }
        }
        Ok(snapshot)
    }
}

#[derive(Clone)]
pub(super) struct GeneratorTaskRouteSpec {
    pub(super) relay: RelayName,
    pub(super) flush_policy: FlushPolicy,
    pub(super) program: CompiledProgramWithMaterializedInterest,
    pub(super) input_projection: GeneratorRouteInputProjection,
    pub(super) output_schema: Arc<CompiledSchema>,
    pub(super) output_services: Arc<RelayBoundaryServices>,
}

impl GeneratorTaskRouteSpec {
    pub(super) fn new(
        route: &GeneratorRoutePlan,
        program: CompiledProgramWithMaterializedInterest,
        output_services: Arc<RelayBoundaryServices>,
    ) -> Self {
        let input_projection = GeneratorRouteInputProjection::new(&program.compiled.input_schema);
        Self {
            relay: route.relay.clone(),
            flush_policy: route.flush_policy.clone(),
            program,
            input_projection,
            output_schema: route.output_schema.clone(),
            output_services,
        }
    }

    pub(super) fn project_input(
        &self,
        context: &RuntimeRecordBatch,
        branch_key: &Option<BranchKey>,
    ) -> error_stack::Result<VmTypedBatch, GeneratorError> {
        self.input_projection
            .project(&self.program.compiled.input_schema, context, branch_key)
    }
}

pub(super) struct GeneratorRouteInputProjection {
    pub(super) uninitialized: VmUninitializedInput,
}

impl Clone for GeneratorRouteInputProjection {
    fn clone(&self) -> Self {
        Self {
            uninitialized: VmUninitializedInput {
                fields: self.uninitialized.fields.clone(),
            },
        }
    }
}

impl GeneratorRouteInputProjection {
    pub(super) fn new(schema: &arrow_schema::Schema) -> Self {
        Self {
            uninitialized: VmUninitializedInput {
                fields: schema
                    .fields()
                    .iter()
                    .filter(|field| field.name().starts_with("output."))
                    .map(|field| field.name().clone())
                    .collect(),
            },
        }
    }

    pub(super) fn project(
        &self,
        schema: &StdArc<arrow_schema::Schema>,
        context: &RuntimeRecordBatch,
        branch_key: &Option<BranchKey>,
    ) -> error_stack::Result<VmTypedBatch, GeneratorError> {
        let side_inputs = HashMap::default();
        let lookup_columns = HashMap::default();
        project_vm_input_batch(
            schema,
            &VmInputProjectionSources {
                carrier: context,
                namespace_batches: &[],
                strict_namespaces: &[],
                keys: std::slice::from_ref(branch_key),
                side_inputs: &side_inputs,
                ingest_metadata: None,
                lookup_columns: &lookup_columns,
                uninitialized: Some(&self.uninitialized),
            },
            None,
        )
        .change_context(GeneratorError::ProjectRouteInput)
    }
}

/// The fixed source fences this generator unit follows. A unit handoff closes only its partition;
/// model changes retain the whole-relay fence.
struct GeneratorSourceGates {
    whole: Arc<RelayDispatchGate>,
    unit: Option<Arc<RelayDispatchGate>>,
}

impl GeneratorSourceGates {
    fn is_closed(&self) -> bool {
        self.whole.is_closed() || self.unit.as_ref().is_some_and(|gate| gate.is_closed())
    }

    async fn wait_open(&self) {
        let Some(unit) = &self.unit else {
            return self.whole.wait_open().await;
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            self.whole.wait_open().await;
            unit.wait_open().await;
            if !self.is_closed() {
                return;
            }
        }
    }

    async fn wait_closed(&self) {
        let unit = async {
            match &self.unit {
                Some(unit) => unit.wait_closed().await,
                None => std::future::pending::<()>().await,
            }
        };
        nervix_primitives::select! {
            _ = self.whole.wait_closed() => {},
            _ = unit => {},
        }
    }
}

/// A generator's part of one branch, or of unparametrized work.
pub(in crate::runtime) struct GeneratorBranchTaskState {
    /// The branch's count of what it has in motion here, which also says whether the branch still
    /// takes new output. None for the one scope of a source without branches.
    work: Option<BranchWork>,
    pub(super) routes: Vec<GeneratorRouteBranchTaskState>,
    /// The branch's newest materialized row, held from the read of one occurrence until the
    /// occurrence evaluates the branch.
    source: Option<RuntimeRow>,
}

impl GeneratorBranchTaskState {
    /// An empty part with one buffer for each of the generator's `routes`.
    pub(in crate::runtime) fn new(work: Option<BranchWork>, routes: usize) -> Self {
        Self {
            work,
            routes: (0..routes)
                .map(|_| GeneratorRouteBranchTaskState::default())
                .collect(),
            source: None,
        }
    }

    /// Keep `row` as the branch's source for this occurrence unless a newer one is already held.
    fn offer_source(&mut self, row: RuntimeRow) {
        if let Some(held) = &self.source
            && !row.metadata().is_newer_than(held.metadata())
        {
            return;
        }
        self.source = Some(row);
    }

    fn route(&mut self, index: usize) -> &mut GeneratorRouteBranchTaskState {
        self.routes
            .get_mut(index)
            .verified("every generator part has one buffer for every compiled route")
    }

    /// Whether the part still buffers output or holds a source row.
    fn holds_rows(&self) -> bool {
        self.source.is_some() || self.routes.iter().any(|route| !route.pending.is_empty())
    }

    /// Whether the partition ends the branch, so the generator adds nothing to it any more.
    fn is_ending(&self) -> bool {
        self.work.as_ref().is_some_and(|work| !work.is_living())
    }

    /// Whether the branch is already removed on this node, so what its routes buffered goes with
    /// it instead of being sent.
    fn is_removed(&self) -> bool {
        self.work.as_ref().is_some_and(BranchWork::is_removed)
    }

    /// Begin what one occurrence makes for the branch.
    fn begin_occurrence(&self) -> GeneratorOccurrence {
        let Some(work) = &self.work else {
            return GeneratorOccurrence::Begun(None);
        };
        match work.start(WorkOrigin::Generated) {
            Some(hold) => GeneratorOccurrence::Begun(Some(hold)),
            None => GeneratorOccurrence::Refused,
        }
    }
}

/// What a generator may add to one branch at one occurrence of its cadence.
enum GeneratorOccurrence {
    /// The branch lives, or the source has no branches. What the occurrence makes stays counted in
    /// the branch by this hold.
    Begun(Option<BranchHold>),
    /// The branch takes nothing new any more.
    Refused,
}

#[derive(Default)]
pub(in crate::runtime) struct GeneratorRouteBranchTaskState {
    pub(super) flush_timer: BranchBufferTimer,
    pub(super) pending: Vec<RelayMessage>,
    pending_bytes: u64,
    /// What the pending messages carry, in the node's line for generators' output, until the
    /// route flushes them or the state is dropped with them.
    held: Option<nervix_execution::HeldBytes>,
    /// The part of the route's relay that this branch has, from the first flush on.
    output: Option<PartUse>,
}

/// How a generator's task reports its output to the node's held memory, resolved when the task
/// starts.
#[derive(Debug, Clone)]
pub(super) struct GeneratorHeldOutput {
    line: nervix_execution::HeldLine,
    pool: crate::runtime_schema::HeldArrowPool,
}

impl GeneratorHeldOutput {
    pub(super) fn of(executor: &nervix_execution::Executor) -> Self {
        Self {
            line: executor
                .held_memory()
                .line(nervix_models::HeldMemoryHolder::Generators),
            pool: crate::runtime_schema::HeldArrowPool::of(executor),
        }
    }
}

impl GeneratorRouteBranchTaskState {
    fn enqueue(
        &mut self,
        message: RelayMessage,
        policy: RuntimeFlushPolicy,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
        held: &GeneratorHeldOutput,
    ) -> BranchBufferTimingResult<bool> {
        self.flush_timer.arm_flush(policy, clock, snapshot)?;
        self.pending_bytes = self
            .pending_bytes
            .checked_add(message.record.batch().estimated_bytes())
            .assured("the count estimates generated rows this route already holds in memory");
        // The program made this row: its buffers count in the node's total from now on, and its
        // bytes in the line until the route lets the row go.
        let batch = message.record.batch();
        batch.claim(&held.pool);
        let pending = self.held.get_or_insert_with(|| held.line.hold_shared(0));
        pending.resize(
            pending
                .bytes()
                .checked_add(batch.held_bytes())
                .assured("the rows one route holds in memory fit in u64"),
        );
        self.pending.push(message);
        Ok(policy.size_boundary_reached(self.pending_bytes))
    }

    fn take_pending(&mut self) -> Vec<RelayMessage> {
        self.pending_bytes = 0;
        self.held = None;
        self.flush_timer.clear();
        std::mem::take(&mut self.pending)
    }
}

pub(super) enum GeneratorProgramOutcome {
    Filtered,
    Output(RuntimeRow),
    MessageError {
        error: RaisedMessageError,
        partial_output: Option<RuntimeRecordBatch>,
    },
}

pub(super) async fn execute_generator_program_on_context(
    executor: &Executor,
    program: &CompiledProgramWithMaterializedInterest,
    input: &VmTypedBatch,
    execution_now: Timestamp,
) -> error_stack::Result<GeneratorProgramOutcome, GeneratorError> {
    let result = execute_program_with_selection_in_context(
        executor,
        &program.compiled,
        input,
        &VmExecutionContext {
            now: execution_now,
            injector: None,
        },
    )
    .await
    .change_context(GeneratorError::Execution)?;
    if result.batch.row_count() == 0 {
        return Ok(GeneratorProgramOutcome::Filtered);
    }
    if result.batch.row_count() != 1 {
        return Err(Report::new(GeneratorError::RowCount {
            rows: result.batch.row_count(),
        }));
    }
    if let Some(side_error) = result.batch.errors().first() {
        return Ok(GeneratorProgramOutcome::MessageError {
            error: program.structured_side_error(
                execution_now,
                format!(
                    "GENERATOR side error {}: {} at {}",
                    side_error.code().as_str(),
                    side_error.reason,
                    side_error.span
                ),
                side_error.span,
                MessageErrorOperation::Set,
            ),
            partial_output: captured_partial_output(&result.batch, 0),
        });
    }
    let batch = vm_typed_batch_selected_rows_to_runtime_batch(&result.batch, &[0])
        .change_context(GeneratorError::OutputRow)?;
    let row = RuntimeRow::new(
        Arc::new(batch),
        0,
        RuntimeRecordMetadata::from_ingested_at_watermarks(execution_now, execution_now),
    )
    .change_context(GeneratorError::OutputRow)?;
    Ok(GeneratorProgramOutcome::Output(row))
}

pub(super) struct GeneratorFlushContext<'a> {
    pub(super) runtime: &'a Runtime,
    pub(super) domain: &'a DomainName,
    pub(super) generator: &'a GeneratorName,
    pub(super) output_relay: &'a RelayName,
    pub(super) output_schema: &'a Arc<CompiledSchema>,
    pub(super) output_services: &'a Arc<RelayBoundaryServices>,
    pub(super) task_events: &'a RuntimeEvents,
    pub(super) executor: &'a Executor,
}

/// Sends the rows one route buffered for one branch, or for unparametrized work, into `output`, the
/// part of the route's relay they belong to.
pub(super) async fn flush_generator_rows(
    context: GeneratorFlushContext<'_>,
    output: error_stack::Result<PartUse, RelayRefusal>,
    messages: Vec<RelayMessage>,
) {
    let GeneratorFlushContext {
        runtime,
        domain,
        generator,
        output_relay,
        output_schema,
        output_services,
        task_events,
        executor,
    } = context;
    let held = GeneratorHeldOutput::of(executor);
    let mut batch = match RelayRecordBatch::from_messages(output_schema.clone(), messages) {
        Ok(batch) => batch,
        Err(error) => {
            task_events.report_error(format!(
                "failed to build generator batch for '{}' in domain '{}': {}",
                generator.as_str(),
                domain.as_str(),
                error
            ));
            return;
        }
    };
    // The flushed batch stays the generator's output until a relay takes it.
    batch.claim_once(&held.pool);
    let _output = held.line.hold_shared(batch.held_bytes());
    let dispatched = match output {
        Ok(part) => {
            output_services
                .send(Sending {
                    runtime,
                    domain,
                    relay: output_relay,
                    part: part.part(),
                    batch: &batch,
                    executor,
                    producer: None,
                    departure: None,
                })
                .await
        }
        Err(cause) => Err(RelayRejection::unplaced(&batch, cause)),
    };
    let admitted = match dispatched {
        Ok(()) => batch.acks.len(),
        Err(unadmitted) => {
            task_events.report_error(format!(
                "failed to flush generator '{}' into relay '{}' in domain '{}': {:#}",
                generator.as_str(),
                output_relay.as_str(),
                domain.as_str(),
                unadmitted.cause,
            ));
            // A remote owner can take a prefix before the remaining rows fail admission.
            batch
                .acks
                .len()
                .checked_sub(unadmitted.rows.acks.len())
                .assured("a relay refusal returns a suffix of the submitted batch")
        }
    };
    for ack in &batch.acks[..admitted] {
        ack.ack_success();
    }
}

impl Runtime {
    pub(super) fn generator_activity_tracker(
        &self,
        domain: &DomainName,
    ) -> Arc<crate::runtime_drain_count::DrainCount> {
        self.inner
            .generator_activity_by_domain
            .entry(domain.clone())
            .or_default()
            .clone()
    }

    async fn flush_generator_branch_route_buffers(
        &self,
        domain: &DomainName,
        generator: &GeneratorName,
        routes: &[(GeneratorTaskRouteSpec, RuntimeFlushPolicy)],
        executor: &Executor,
        parts: &GeneratorParts,
        branch: &parts::GeneratorBranch,
    ) {
        let removed = branch
            .with_state(parts, |state| state.is_removed())
            .unwrap_or(false);
        for (route_index, (route, _)) in routes.iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            let pending = branch
                .with_state(parts, |state| state.route(route_index).take_pending())
                .unwrap_or_default();
            if pending.is_empty() || removed {
                continue;
            }
            flush_generator_rows(
                GeneratorFlushContext {
                    runtime: self,
                    domain,
                    generator,
                    output_relay: &route.relay,
                    output_schema: &route.output_schema,
                    output_services: &route.output_services,
                    task_events: &self.inner.events,
                    executor,
                },
                branch.output_part(parts, route_index, &route.output_services),
                pending,
            )
            .await;
        }
    }

    async fn flush_generator_route_buffers(
        &self,
        domain: &DomainName,
        generator: &GeneratorName,
        routes: &[(GeneratorTaskRouteSpec, RuntimeFlushPolicy)],
        executor: &Executor,
        parts: &GeneratorParts,
    ) {
        let branches = parts.branches();
        for branch in branches.iter() {
            self.flush_generator_branch_route_buffers(
                domain, generator, routes, executor, parts, &branch,
            )
            .await;
        }
    }

    /// Delivers at once what the routes buffered for every branch its partition is ending, so that
    /// no flush deadline holds the end of the branch back, and ends its part. What a branch that
    /// is already removed left here goes with it.
    async fn release_ending_generator_branches(
        &self,
        domain: &DomainName,
        generator: &GeneratorName,
        routes: &[(GeneratorTaskRouteSpec, RuntimeFlushPolicy)],
        executor: &Executor,
        parts: &GeneratorParts,
    ) {
        let branches = parts.branches();
        for branch in branches.iter() {
            nervix_primitives::task::consume_budget().await;
            let ending = branch
                .with_state(parts, |state| state.is_ending())
                .unwrap_or(false);
            if !ending {
                continue;
            }
            self.flush_generator_branch_route_buffers(
                domain, generator, routes, executor, parts, &branch,
            )
            .await;
            parts.end_ending(&branch);
        }
    }

    /// Starts the task of one generator unit. It ends when its domain stops or when the returned
    /// handle stops it, and either way it first finishes the occurrence in hand and flushes what
    /// its routes buffered.
    pub(in crate::runtime) fn spawn_generator_task(
        &self,
        domain: &DomainName,
        shutdown_tx: &watch::Sender<bool>,
        spec: GeneratorTaskSpec,
    ) -> error_stack::Result<GeneratorTask, GeneratorError> {
        let GeneratorTaskSpec {
            name,
            unit,
            each,
            source_relay,
            source_parametrization,
            context_projection,
            routes,
        } = spec;
        let start = || GeneratorError::Start {
            domain: domain.clone(),
            generator: name.clone(),
        };
        let cadence = match self.bind_domain_cadence(domain, each, DomainCadenceStart::Immediate) {
            Ok(cadence) => cadence,
            Err(error) => {
                return Err(error
                    .change_context(GeneratorError::Cadence)
                    .change_context(start()));
            }
        };
        let domain_clock = cadence.clock().clone();
        let ack_tracker = self.domain_ack_root_tracker(domain);
        let mut flushed_routes = Vec::with_capacity(routes.len());
        for route in routes {
            let flush_policy = match Self::parse_runtime_node_flush_policy(
                &route.flush_policy,
                self.data_plane_settings().immediate_flush_minimum(),
            ) {
                Ok(flush_policy) => flush_policy,
                Err(error) => {
                    return Err(error
                        .change_context(GeneratorError::FlushPolicy {
                            relay: route.relay.clone(),
                        })
                        .change_context(start()));
                }
            };
            flushed_routes.push((route, flush_policy));
        }
        let routes = flushed_routes;
        let task_domain = domain.clone();
        let task_generator = name.clone();
        let source_gate = self
            .inner
            .relay_boundary_fanouts
            .get(&DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Relay,
                source_relay.clone(),
            ))
            .map(|fanout| GeneratorSourceGates {
                whole: fanout.dispatch_gate(),
                unit: fanout.unit_dispatch_gate(unit),
            });
        let Some(source_gate) = source_gate else {
            let error = Report::new(GeneratorError::MissingSourceGate {
                relay: source_relay.clone(),
            });
            return Err(error.change_context(start()));
        };
        let quiesce_counters = self.unit_quiesce_counters(
            domain,
            NodeUnitRef::new(NodeRef::new(ModelKind::Generator, &name), unit),
        );
        // The generator's admissions, and its deliveries to other nodes as a route's flush is due,
        // reserve through its unit's executor, bound to the unit's quiesce scope.
        let task_executor = self.unit_executor(&quiesce_counters);
        // Its programs, and its deliveries as something else forces a flush, count for the unit too
        // and are admitted as the node's own work is.
        let outside_quiesce = task_executor.outside_quiesce();
        let mut shutdown_rx = shutdown_tx.subscribe();
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        let mut domain_status_rx = self.inner.domain_status_changed.subscribe();
        let mut local_intake_rx = self.inner.local_intake.subscribe();
        let generator_activity = self.generator_activity_tracker(domain);
        let runtime = self.clone();
        let task_events = self.inner.events.clone();

        #[cfg_attr(
            nervix_lint,
            nervix::context(
                recurring,
                reason = "the retained generator task consumes every domain cadence occurrence"
            )
        )]
        let task = nervix_primitives::task::spawn(async move {
            // The installation that started this generator publishes its domain's routing once
            // the whole domain is in place; a stop, or the domain dropping its sender, ends the wait.
            let mut routing_stop = shutdown_rx.clone();
            let stopped = async move {
                routing_stop
                    .wait_for(|stopped| *stopped)
                    .await
                    .discarded("a signalled stop and a dropped domain sender both end the wait");
            };
            let Some(shared_routing) = runtime.wait_for_domain_routing(&task_domain, stopped).await
            else {
                return;
            };
            let mut routing = DomainRoutingCache::new(shared_routing);
            let held_output = GeneratorHeldOutput::of(&task_executor);
            let mut source_generation = MaterializedGenerationReadCache::default();
            let mut activity = DomainActivityGuard::new(generator_activity);
            let mut quiesce_activity = Some(NodeQuiesceWorkGuard::begin(quiesce_counters.clone()));
            let mut cadence = cadence;
            let cadence_cancellation = CancellationToken::new();
            let mut pending_occurrence = None::<DomainCadenceOccurrence>;
            let mut parts = GeneratorParts::new(
                &runtime,
                &task_domain,
                &task_generator,
                unit,
                source_parametrization.parametrizer(),
                routes.len(),
            );

            loop {
                nervix_primitives::task::consume_budget().await;
                parts.follow().await;
                if *local_intake_rx.borrow_and_update() == LocalIntake::Closed {
                    source_generation.clear();
                    // A terminating node admits no new work. The generator releases what its
                    // routes buffered and produces nothing further until the domain stops it.
                    runtime
                        .flush_generator_route_buffers(
                            &task_domain,
                            &task_generator,
                            &routes,
                            &outside_quiesce,
                            &parts,
                        )
                        .await;
                    quiesce_activity.take();
                    activity.set_active(false);
                    nervix_primitives::select! {
                        stopped = shutdown_rx.wait_for(|stopped| *stopped) => {
                            stopped.discarded(
                                "a signalled stop and a dropped domain sender both end this \
                                 generator",
                            );
                        }
                        () = task_stop.cancelled() => {}
                    }
                    break;
                }
                if source_gate.is_closed() {
                    source_generation.clear();
                    pending_occurrence = None;
                    runtime
                        .flush_generator_route_buffers(
                            &task_domain,
                            &task_generator,
                            &routes,
                            &outside_quiesce,
                            &parts,
                        )
                        .await;
                    quiesce_activity.take();
                    activity.set_active(false);
                    nervix_primitives::select! {
                        _ = source_gate.wait_open() => {}
                        changed = shutdown_rx.changed() => {
                            if changed.is_err() || *shutdown_rx.borrow() {
                                break;
                            }
                        }
                        () = task_stop.cancelled() => break,
                    }
                    if quiesce_activity.is_none() {
                        quiesce_activity =
                            Some(NodeQuiesceWorkGuard::begin(quiesce_counters.clone()));
                    }
                    continue;
                }
                if domain_clock.holds_intake() {
                    source_generation.clear();
                    pending_occurrence = None;
                    runtime
                        .flush_generator_route_buffers(
                            &task_domain,
                            &task_generator,
                            &routes,
                            &outside_quiesce,
                            &parts,
                        )
                        .await;
                    quiesce_activity.take();
                    activity.set_active(false);
                    nervix_primitives::select! {
                        changed = shutdown_rx.changed() => {
                            if changed.is_err() || *shutdown_rx.borrow() {
                                break;
                            }
                        }
                        () = task_stop.cancelled() => break,
                        changed = domain_status_rx.changed() => {
                            if changed.is_err() {
                                break;
                            }
                        }
                        changed = local_intake_rx.changed() => {
                            if changed.is_err() {
                                break;
                            }
                        }
                        _ = source_gate.wait_closed() => {}
                    }
                    continue;
                }
                if quiesce_activity.is_none() {
                    quiesce_activity = Some(NodeQuiesceWorkGuard::begin(quiesce_counters.clone()));
                }
                activity.set_active(true);
                let mut did_scheduled_work = false;
                runtime
                    .release_ending_generator_branches(
                        &task_domain,
                        &task_generator,
                        &routes,
                        &outside_quiesce,
                        &parts,
                    )
                    .await;

                if let Some(occurrence) = pending_occurrence.take() {
                    did_scheduled_work = true;
                    let due_at = occurrence.due_at();
                    // A generator's output is new work: it waits for room in Data before the
                    // generator produces it, holding nothing, so a node whose Data is full stops
                    // generating until room returns. The admission is kept until the occurrence's
                    // records are buffered, where their bytes count on their own.
                    let mut reserving = std::pin::pin!(
                        task_executor.reserve_admission(nervix_execution::DataKind::Source)
                    );
                    let admitted = loop {
                        nervix_primitives::select! {
                            biased;
                            () = task_stop.cancelled() => break None,
                            changed = shutdown_rx.changed() => {
                                if changed.is_err() || *shutdown_rx.borrow() {
                                    break None;
                                }
                            }
                            admitted = &mut reserving => break Some(admitted),
                        }
                    };
                    let _admission = match admitted {
                        None => break,
                        Some(Ok(admission)) => admission,
                        Some(Err(error)) => {
                            task_events.report_error(format!(
                                "generator '{}' in domain '{}' was refused room for its output at \
                                 '{due_at}': {error:#}",
                                task_generator.as_str(),
                                task_domain.as_str(),
                            ));
                            break;
                        }
                    };

                    let mut state_load_failed = false;
                    let mut state = match runtime
                        .materialized_unit_records_from_owner(
                            routing.load(),
                            &mut source_generation,
                            &task_domain,
                            &source_relay,
                            unit,
                        )
                        .await
                    {
                        Ok(state) => state,
                        Err(error) => {
                            state_load_failed = true;
                            task_events.report_error(format!(
                                "failed to read materialized state for generator '{}' from relay \
                                 '{}' in domain '{}': {error:#}",
                                task_generator.as_str(),
                                source_relay.as_str(),
                                task_domain.as_str(),
                            ));
                            Vec::new().into()
                        }
                    };

                    // Records arrive with the branch they were materialized in, so each goes to
                    // that branch's part by its typed identity. An uncached snapshot's admission
                    // stays with `state` through evaluation and dispatch.
                    if !state_load_failed {
                        parts.offer_sources(&mut state, &task_events).await;
                    }

                    if !state_load_failed {
                        if source_gate.is_closed()
                            || runtime.local_intake_is_closed()
                            || domain_clock.holds_intake()
                        {
                            parts.withdraw_sources().await;
                            continue;
                        }
                        let execution_now = match domain_clock.snapshot() {
                            Ok(snapshot) => snapshot.now(),
                            Err(error) => {
                                task_events.report_error(format!(
                                    "generator '{}' in domain '{}' could not obtain its fresh \
                                     execution time for the occurrence due at '{due_at}': \
                                     {error:#}",
                                    task_generator.as_str(),
                                    task_domain.as_str(),
                                ));
                                break;
                            }
                        };
                        let branches = parts.branches();
                        for branch in branches.iter() {
                            nervix_primitives::task::consume_budget().await;
                            let sampled = branch.with_state(&parts, |state| state.source.take());
                            let Some(source_record) = sampled.flatten() else {
                                // Flush buffered rows of branches that are no longer in this
                                // unit's partition before ending their part, so a key moving to
                                // another partition does not lose rows waiting for their route
                                // flush deadline.
                                runtime
                                    .flush_generator_branch_route_buffers(
                                        &task_domain,
                                        &task_generator,
                                        &routes,
                                        &outside_quiesce,
                                        &parts,
                                        &branch,
                                    )
                                    .await;
                                parts.end_moved(&branch);
                                continue;
                            };
                            // The branch counts what this occurrence makes from before the
                            // programs run until the output has been delivered.
                            let Some(GeneratorOccurrence::Begun(in_motion)) =
                                branch.with_state(&parts, |state| state.begin_occurrence())
                            else {
                                continue;
                            };
                            let branch_key = branch.key.clone();
                            let source_metadata = source_record.metadata().clone();
                            // Projection, not reconstruction: the row already shares its
                            // carrier columns and this narrows them to the one row.
                            let source_batch = Arc::new(source_record.one_row_batch());
                            let context = match context_projection
                                .project(source_batch.as_ref(), &branch_key)
                            {
                                Ok(context) => context,
                                Err(error) => {
                                    task_events.report_error(format!(
                                        "failed to prepare generator '{}' context in domain '{}' \
                                         ({}): {error:#}",
                                        task_generator.as_str(),
                                        task_domain.as_str(),
                                        BranchScope::from(&branch_key),
                                    ));
                                    continue;
                                }
                            };
                            let mut materialized_state_snapshot = None;

                            for (route_index, (route, flush_policy)) in routes.iter().enumerate() {
                                nervix_primitives::task::consume_budget().await;
                                let input = match route.project_input(&context, &branch_key) {
                                    Ok(input) => input,
                                    Err(error) => {
                                        task_events.report_error(format!(
                                            "failed to prepare generator '{}' route '{}' input in \
                                             domain '{}' ({}): {error:#}",
                                            task_generator.as_str(),
                                            route.relay.as_str(),
                                            task_domain.as_str(),
                                            BranchScope::from(&branch_key),
                                        ));
                                        continue;
                                    }
                                };
                                match execute_generator_program_on_context(
                                    &outside_quiesce,
                                    &route.program,
                                    &input,
                                    execution_now,
                                )
                                .await
                                {
                                    Ok(GeneratorProgramOutcome::Filtered) => {}
                                    Ok(GeneratorProgramOutcome::Output(record)) => {
                                        let (mut acks, _completion) =
                                            AckSet::tracked_root(ack_tracker.clone());
                                        if let Some(in_motion) = &in_motion {
                                            acks.hold(in_motion.clone());
                                        }
                                        let failure_acks = acks.clone();
                                        let flush_snapshot = match domain_clock.snapshot() {
                                            Ok(snapshot) => snapshot,
                                            Err(error) => {
                                                let reason = format!(
                                                    "generator '{}' in domain '{}' could not read \
                                                     the clock while buffering route '{}': {error}",
                                                    task_generator.as_str(),
                                                    task_domain.as_str(),
                                                    route.relay.as_str(),
                                                );
                                                task_events.report_error(reason.clone());
                                                acks.no_ack(reason);
                                                continue;
                                            }
                                        };
                                        let message = RelayMessage {
                                            key: branch_key.clone(),
                                            record,
                                            acks,
                                        };
                                        let enqueued = branch
                                            .with_state(&parts, |state| {
                                                let buffer = state.route(route_index);
                                                let enqueued = buffer.enqueue(
                                                    message,
                                                    *flush_policy,
                                                    &domain_clock,
                                                    &flush_snapshot,
                                                    &held_output,
                                                );
                                                enqueued
                                                    .map(|full| full.then(|| buffer.take_pending()))
                                            })
                                            .verified(
                                                "this task took the branch's source from the same \
                                                 part and alone ends it",
                                            );
                                        let full = match enqueued {
                                            Ok(full) => full,
                                            Err(error) => {
                                                let reason = format!(
                                                    "generator '{}' in domain '{}' could not \
                                                     start route '{}' flush deadline: {error}",
                                                    task_generator.as_str(),
                                                    task_domain.as_str(),
                                                    route.relay.as_str(),
                                                );
                                                task_events.report_error(reason.clone());
                                                failure_acks.no_ack(reason);
                                                continue;
                                            }
                                        };
                                        if let Some(pending) = full {
                                            flush_generator_rows(
                                                GeneratorFlushContext {
                                                    runtime: &runtime,
                                                    domain: &task_domain,
                                                    generator: &task_generator,
                                                    output_relay: &route.relay,
                                                    output_schema: &route.output_schema,
                                                    output_services: &route.output_services,
                                                    task_events: &task_events,
                                                    executor: &task_executor,
                                                },
                                                branch.output_part(
                                                    &parts,
                                                    route_index,
                                                    &route.output_services,
                                                ),
                                                pending,
                                            )
                                            .await;
                                        }
                                    }
                                    Ok(GeneratorProgramOutcome::MessageError {
                                        error,
                                        partial_output,
                                    }) => {
                                        if materialized_state_snapshot.is_none() {
                                            materialized_state_snapshot = match context_projection
                                                .materialized_state_snapshot(source_batch.as_ref())
                                            {
                                                Ok(snapshot) => Some(snapshot),
                                                Err(error) => {
                                                    task_events.report_error(format!(
                                                        "failed to capture generator '{}' \
                                                         materialized state in domain '{}' ({}): \
                                                         {error:#}",
                                                        task_generator.as_str(),
                                                        task_domain.as_str(),
                                                        BranchScope::from(&branch_key),
                                                    ));
                                                    continue;
                                                }
                                            };
                                        }
                                        let materialized_state = materialized_state_snapshot
                                            .as_ref()
                                            .verified(
                                                "the branch above takes the snapshot and \
                                                 continues when it cannot",
                                            )
                                            .clone();
                                        let (mut acks, _completion) =
                                            AckSet::tracked_root(ack_tracker.clone());
                                        if let Some(in_motion) = &in_motion {
                                            acks.hold(in_motion.clone());
                                        }
                                        runtime
                                            .handle_structured_message_error(MessageErrorHandling {
                                                executor: &task_executor,
                                                routing: Some(routing.load()),
                                                domain: &task_domain,
                                                node_kind: ModelKind::Generator,
                                                node: &ModelName::from(&task_generator),
                                                arms: Some(ErrorArmsSite::Route(route_index)),
                                                message: RelayMessage {
                                                    key: branch_key.clone(),
                                                    record: RuntimeRow::new(
                                                        source_batch.clone(),
                                                        0,
                                                        source_metadata.clone(),
                                                    )
                                                    .verified(
                                                        "the generator decodes one source row per \
                                                         tick before reaching here",
                                                    ),
                                                    acks,
                                                },
                                                error,
                                                partial_output,
                                                materialized_state,
                                                ingest_metadata: None,
                                                execution_now,
                                            })
                                            .await;
                                    }
                                    Err(error) => {
                                        task_events.report_error(format!(
                                            "failed to execute generator '{}' route '{}' in \
                                             domain '{}' ({}): {error:#}",
                                            task_generator.as_str(),
                                            route.relay.as_str(),
                                            task_domain.as_str(),
                                            BranchScope::from(&branch_key),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }

                let mut flushed_any_branch = false;
                let flush_snapshot = match domain_clock.snapshot() {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        task_events.report_error(format!(
                            "generator '{}' in domain '{}' could not inspect route flush \
                             deadlines: {error:#}",
                            task_generator.as_str(),
                            task_domain.as_str(),
                        ));
                        break;
                    }
                };
                let branches = parts.branches();
                for branch in branches.iter() {
                    nervix_primitives::task::consume_budget().await;
                    for (route_index, (route, _)) in routes.iter().enumerate() {
                        let due = branch.with_state(&parts, |state| {
                            let buffer = state.route(route_index);
                            let due = buffer.flush_timer.is_due(&domain_clock, &flush_snapshot);
                            due.map(|due| due.then(|| buffer.take_pending()))
                        });
                        let pending = match due {
                            Some(Ok(Some(pending))) => pending,
                            Some(Ok(None)) | None => continue,
                            Some(Err(error)) => {
                                task_events.report_error(format!(
                                    "generator '{}' in domain '{}' could not inspect route '{}' \
                                     flush deadline: {error:#}",
                                    task_generator.as_str(),
                                    task_domain.as_str(),
                                    route.relay.as_str(),
                                ));
                                continue;
                            }
                        };
                        if !pending.is_empty() {
                            flush_generator_rows(
                                GeneratorFlushContext {
                                    runtime: &runtime,
                                    domain: &task_domain,
                                    generator: &task_generator,
                                    output_relay: &route.relay,
                                    output_schema: &route.output_schema,
                                    output_services: &route.output_services,
                                    task_events: &task_events,
                                    executor: &outside_quiesce,
                                },
                                branch.output_part(&parts, route_index, &route.output_services),
                                pending,
                            )
                            .await;
                        }
                        flushed_any_branch = true;
                    }
                    parts.end_moved(&branch);
                }
                did_scheduled_work |= flushed_any_branch;

                if did_scheduled_work {
                    continue;
                }

                let mut route_buffer_flush_deadlines = Vec::new();
                for branch in branches.iter() {
                    nervix_primitives::task::consume_budget().await;
                    branch.with_state(&parts, |state| {
                        for route in &state.routes {
                            route_buffer_flush_deadlines.extend(route.flush_timer.deadline());
                        }
                    });
                }
                let has_route_buffer_flush_deadlines = !route_buffer_flush_deadlines.is_empty();
                let logical_occurrence_wake = cadence.next(&cadence_cancellation);
                let route_buffer_flush_wait =
                    wait_for_branch_buffer_deadlines(&domain_clock, route_buffer_flush_deadlines);

                nervix_primitives::select! {
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    () = task_stop.cancelled() => break,
                    occurrence = logical_occurrence_wake => {
                        match occurrence {
                            Ok(occurrence) => pending_occurrence = Some(occurrence),
                            Err(error) => {
                                task_events.report_error(format!(
                                    "generator '{}' in domain '{}' could not advance its \
                                     cadence: {error:#}",
                                    task_generator.as_str(),
                                    task_domain.as_str(),
                                ));
                                break;
                            }
                        }
                    }
                    result = route_buffer_flush_wait,
                        if has_route_buffer_flush_deadlines =>
                    {
                        if let Err(error) = result {
                            task_events.report_error(format!(
                                "generator '{}' in domain '{}' could not wait for a route flush \
                                 deadline: {error:#}",
                                task_generator.as_str(),
                                task_domain.as_str(),
                            ));
                            break;
                        }
                    }
                    changed = domain_status_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                    changed = local_intake_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                    _ = source_gate.wait_closed() => {}
                    () = parts.changed() => {}
                }
            }
            runtime
                .flush_generator_route_buffers(
                    &task_domain,
                    &task_generator,
                    &routes,
                    &outside_quiesce,
                    &parts,
                )
                .await;
        });
        Ok(GeneratorTask { stop, task })
    }
}

/// The running task of one generator unit and its own stop.
pub(in crate::runtime) struct GeneratorTask {
    stop: CancellationToken,
    task: JoinHandle<()>,
}

impl GeneratorTask {
    /// Stops this generator unit and waits until its task has ended, with no limit of its own:
    /// the task finishes the occurrence in hand and flushes what its routes buffered first.
    pub(in crate::runtime) async fn stop(self) {
        let Self { stop, task } = self;
        stop.cancel();
        task.join_after_shutdown("generator").await;
    }

    /// The task alone, for a stop that does not use the unit's own: a domain stop ends it through
    /// the domain's shutdown signal, and a drop destroys it at once with what it holds.
    pub(in crate::runtime) fn into_task(self) -> JoinHandle<()> {
        self.task
    }

    /// A handle for `task`, which stands for a generator unit's task in tests of what stops it.
    #[cfg(test)]
    pub(in crate::runtime) fn standing_for(task: JoinHandle<()>) -> Self {
        Self {
            stop: CancellationToken::new(),
            task,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{
        CreateSchema, ErrorArms, ParseAsType, ProcessorOutput, SchemaField, Timestamp,
    };
    use nervix_primitives::sync::StdArc;
    use nonzero_ext::nonzero;
    use ordered_float::OrderedFloat;

    use super::*;
    use crate::{runtime_ack::AckOutcome, runtime_schema::RuntimeValue};

    fn planned_route(output: ProcessorOutput, schema: Arc<CompiledSchema>) -> GeneratorRoutePlan {
        let program =
            nervix_vm::lower_set_only_route(&output.construction, schema.arrow_schema().as_ref())
                .assured("the fixture declares a valid set-only route");
        GeneratorRoutePlan {
            relay: output.relay,
            program,
            flush_policy: output
                .flush_policy
                .assured("the fixture declares an explicit flush policy"),
            output_schema: schema,
        }
    }
    #[nervix_primitives::test]
    async fn flushed_generator_rows_resolve_when_the_consumer_answers() {
        let runtime = Runtime::default();
        let domain = domain("generator_acknowledgements");
        install_unpaced_test_domain(&runtime, &domain);
        let generator = named("synth");
        let relay = named("generated_rows");
        let tracker = runtime.domain_ack_root_tracker(&domain);
        let services = Arc::new(RelayBoundaryServices::new(
            RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(1)),
            &RemoteRuntimeConsumers::default(),
            None,
            RelayPartitioning::Whole,
            tracker.clone(),
        ));
        let mut consumer = services
            .fanout
            .register_reader(&test_reader("consumer"), AckMode::Attached);
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        let flush_context = || GeneratorFlushContext {
            runtime: &runtime,
            domain: &domain,
            generator: &generator,
            output_relay: &relay,
            output_schema: &schema,
            output_services: &services,
            task_events: &runtime.inner.events,
            executor: runtime.executor(),
        };
        let (accepted, accepted_completion) = AckSet::tracked_root(tracker.clone());
        let (refused, refused_completion) = AckSet::tracked_root(tracker.clone());
        let messages = vec![
            RelayMessage {
                key: None,
                record: test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
                acks: accepted,
            },
            RelayMessage {
                key: None,
                record: test_runtime_row([("value".to_string(), RuntimeValue::I64(2))]),
                acks: refused,
            },
        ];
        flush_generator_rows(flush_context(), services.bind_part(&None, None), messages).await;

        let budget = Duration::from_secs(5);
        let delivered = nervix_primitives::time::timeout(budget, consumer.recv())
            .await
            .expect("the relay delivers the generated batch")
            .expect("the attached consumer stays open");
        let [accepted, refused] = &*delivered.acks else {
            panic!("the consumer must receive one acknowledgement for each generated row");
        };
        assert_eq!(
            runtime.local_domain_drain_status(&domain).outstanding_acks,
            2,
            "both rows still await a consumer",
        );
        accepted.ack_success();
        const REFUSAL: &str = "consumer refused the generated row";
        refused.no_ack(REFUSAL);

        assert_eq!(
            nervix_primitives::time::timeout(budget, refused_completion.wait())
                .await
                .expect("the refused row must finish"),
            AckOutcome::NoAck(REFUSAL.to_string()),
        );
        assert_eq!(
            nervix_primitives::time::timeout(budget, accepted_completion.wait())
                .await
                .expect("the accepted row must finish when its consumer answers"),
            AckOutcome::Ack,
        );
        assert_eq!(
            runtime.local_domain_drain_status(&domain).outstanding_acks,
            0,
            "a drain has no generated rows left"
        );
        drop(delivered);

        services.fanout.end_execution(RelayEnd::Stopped);

        let (unadmitted, completion) = AckSet::tracked_root(tracker);
        let messages = vec![RelayMessage {
            key: None,
            record: test_runtime_row([("value".to_string(), RuntimeValue::I64(3))]),
            acks: unadmitted,
        }];
        flush_generator_rows(flush_context(), services.bind_part(&None, None), messages).await;
        assert_eq!(
            nervix_primitives::time::timeout(budget, completion.wait())
                .await
                .expect("the relay refusal must resolve the root"),
            AckOutcome::NoAck(RelayRefusal::ServiceLifetimeEnded.to_string()),
        );
        assert_eq!(
            runtime.local_domain_drain_status(&domain).outstanding_acks,
            0
        );
    }

    #[test]
    fn generator_route_honors_each_size_boundary() {
        let clock = test_domain_clock(&domain("generator_flush_size"));
        let snapshot = clock
            .snapshot()
            .assured("the fixture installs a running unpaced clock");
        let mut state = GeneratorRouteBranchTaskState::default();
        let executor = nervix_execution::Executor::default();
        let held = GeneratorHeldOutput::of(&executor);
        let record = test_runtime_row([("value".to_string(), RuntimeValue::I64(7))]);
        let carried = record.batch().held_bytes();
        let should_flush = state
            .enqueue(
                RelayMessage {
                    key: None,
                    record,
                    acks: AckSet::empty(),
                },
                RuntimeFlushPolicy::Each {
                    interval: Duration::from_secs(60),
                    max_batch_size: 1,
                },
                &clock,
                &snapshot,
                &held,
            )
            .assured("the fixture clock and logical deadline belong to the same generation");

        assert!(should_flush);
        let report = executor.held_memory().report();
        assert_eq!(
            report.bytes_of(nervix_models::HeldMemoryHolder::Generators),
            Some(carried),
            "the pending row shows in the generators' line"
        );
        assert!(
            report.total_bytes >= carried,
            "the row's buffers count in the total"
        );
        let taken = state.take_pending();
        assert_eq!(taken.len(), 1);
        assert_eq!(
            executor
                .held_memory()
                .report()
                .bytes_of(nervix_models::HeldMemoryHolder::Generators),
            Some(0),
            "the line lets the row go with the flush"
        );
        drop(taken);
        assert_eq!(executor.held_memory().report().total_bytes, 0);
        assert!(state.pending.is_empty());
        assert!(state.flush_timer.deadline().is_none());
    }

    #[nervix_primitives::test]
    async fn accepted_work_generator_keeps_its_projected_state_while_waiting() {
        let source_schema = test_schema(&[
            ("tenant", ParseAsType::String),
            ("amount", ParseAsType::I64),
            (
                "samples",
                ParseAsType::Array {
                    element: Box::new(ParseAsType::F32),
                    len: nonzero!(2u32),
                },
            ),
            (
                "labels",
                ParseAsType::Vec {
                    element: Box::new(ParseAsType::String),
                },
            ),
        ]);
        let output_schema = test_schema(&[
            ("tenant", ParseAsType::String),
            ("amount", ParseAsType::I64),
            (
                "samples",
                ParseAsType::Array {
                    element: Box::new(ParseAsType::F32),
                    len: nonzero!(2u32),
                },
            ),
            (
                "labels",
                ParseAsType::Vec {
                    element: Box::new(ParseAsType::String),
                },
            ),
        ]);
        let branch_schema = test_schema(&[("tenant", ParseAsType::String)]);
        let output = ProcessorOutput {
            relay: named("generated_notifications"),
            construction: construction(
                "SET tenant = branch.tenant, amount = relay_state.notifications.amount + 1, \
                 samples = relay_state.notifications.samples, labels = \
                 relay_state.notifications.labels",
            ),
            flush_policy: Some(FlushPolicy::Each {
                interval: "100ms".to_string(),
                max_batch_size: "1MiB".to_string(),
            }),
            error_arms: ErrorArms::NONE,
            parametrization: None,
        };
        let route = planned_route(output, output_schema.clone());

        let program = compile_generator_set_program(
            &named("synth_notifications"),
            &named("notifications"),
            &route,
            GeneratorSetProgramSchemas {
                output: RuntimeVmSchema {
                    schema: output_schema.arrow_schema(),
                    sensitivity: VmSchemaSensitivity::default(),
                },
                source: RuntimeVmSchema {
                    schema: source_schema.arrow_schema(),
                    sensitivity: VmSchemaSensitivity::default(),
                },
                branch: Some(RuntimeVmSchema {
                    schema: branch_schema.arrow_schema(),
                    sensitivity: VmSchemaSensitivity::default(),
                }),
            },
            None,
            offloaded_vm_settings(),
        )
        .expect("generator set program must compile");

        let samples = RuntimeValue::Array(vec![
            RuntimeValue::F32(OrderedFloat(1.0)),
            RuntimeValue::F32(OrderedFloat(2.5)),
        ]);
        let labels = RuntimeValue::Vec(vec![
            RuntimeValue::String("api".to_string()),
            RuntimeValue::String("prod".to_string()),
        ]);
        let source = source_schema
            .batch_from_test_rows([[
                (
                    "tenant".to_string(),
                    RuntimeValue::String("acme".to_string()),
                ),
                ("amount".to_string(), RuntimeValue::I64(7)),
                ("samples".to_string(), samples.clone()),
                ("labels".to_string(), labels.clone()),
            ]])
            .expect("generator source batch must build");
        let branch_key = string_branch_key("tenant", "acme");
        let context_projection = GeneratorContextProjection::new(
            &named("notifications"),
            source_schema.arrow_schema().as_ref(),
            Some(branch_schema.arrow_schema().as_ref()),
        );
        let context = context_projection
            .project(&source, &branch_key)
            .expect("generator context must project");
        let source_samples = source
            .schema()
            .index_of("samples")
            .expect("source samples column must exist");
        let context_samples = context
            .schema()
            .index_of("relay_state.notifications.samples")
            .expect("context samples column must exist");
        assert!(StdArc::ptr_eq(
            source.batch().column(source_samples),
            context.batch().column(context_samples),
        ));
        let input = GeneratorRouteInputProjection::new(&program.compiled.input_schema)
            .project(&program.compiled.input_schema, &context, &branch_key)
            .expect("generator route input must project");
        let input_samples = input
            .schema()
            .index_of("relay_state.notifications.samples")
            .expect("route input samples column must exist");
        let input_samples = input.column(input_samples).to_array_ref();
        assert!(StdArc::ptr_eq(
            context.batch().column(context_samples),
            &input_samples,
        ));

        let executor = single_worker_executor();
        let output = accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuSemaphore::DataPath,
            execute_generator_program_on_context(
                &executor,
                &program,
                &input,
                Timestamp::from_unix_nanos(1),
            ),
        )
        .await
        .expect("generator program must execute");
        let GeneratorProgramOutcome::Output(output) = output else {
            panic!("generator program must emit one row");
        };

        assert_eq!(
            row_value(&output, "tenant"),
            Some(RuntimeValue::String("acme".to_string()))
        );
        assert_eq!(row_value(&output, "amount"), Some(RuntimeValue::I64(8)));
        assert_eq!(row_value(&output, "samples"), Some(samples));
        assert_eq!(row_value(&output, "labels"), Some(labels));
    }

    #[test]
    fn generator_branch_binding_retains_sensitivity() {
        let source_schema = test_schema(&[("value", ParseAsType::String)]);
        let output_schema = test_schema(&[("tenant", ParseAsType::String)]);
        let branch_schema = compile_schema(&CreateSchema {
            labels: Default::default(),
            name: named("tenant_branch"),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: true,
            }],
        });
        let output = ProcessorOutput {
            relay: named("generated_notifications"),
            construction: construction("SET tenant = branch.tenant"),
            flush_policy: Some(FlushPolicy::Immediate),
            error_arms: ErrorArms::NONE,
            parametrization: None,
        };
        let route = planned_route(output, output_schema.clone());

        let error = compile_generator_set_program(
            &named("synth_notifications"),
            &named("notifications"),
            &route,
            GeneratorSetProgramSchemas {
                output: RuntimeVmSchema {
                    schema: output_schema.arrow_schema(),
                    sensitivity: output_schema.vm_sensitivity(),
                },
                source: RuntimeVmSchema {
                    schema: source_schema.arrow_schema(),
                    sensitivity: source_schema.vm_sensitivity(),
                },
                branch: Some(RuntimeVmSchema {
                    schema: branch_schema.arrow_schema(),
                    sensitivity: branch_schema.vm_sensitivity(),
                }),
            },
            None,
            nervix_vm::VmSettings::default(),
        )
        .expect_err("a sensitive branch value cannot initialize a non-sensitive output");

        assert!(
            matches!(
                error.current_context(),
                RuntimeVmCompileError::CompileGeneratorOutput { generator, relay }
                    if generator.as_str() == "synth_notifications"
                        && relay.as_str() == "generated_notifications"
            ),
            "the compile failure must name the generator and its output: {error:#}"
        );
        assert!(
            error.downcast_ref::<nervix_vm::CompileError>().is_some(),
            "the VM's own compile failure must stay beneath: {error:#}"
        );
        let rendered = format!("{error:#}");
        assert!(rendered.contains("sensitive"), "{rendered}");
    }

    #[nervix_primitives::test]
    async fn a_generator_that_cannot_start_names_itself_its_domain_and_the_step() {
        let runtime = Runtime::default();
        let edge = domain("edge");
        let (shutdown_tx, _shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let source_schema = test_schema(&[("value", ParseAsType::String)]);
        let spec = || GeneratorTaskSpec {
            unit: Unit::SINGLE,
            name: named("synth_notifications"),
            each: "1s".parse().assured("one second is a valid cadence"),
            source_relay: named("notifications"),
            source_parametrization: ResolvedParametrization::unparametrized(),
            context_projection: GeneratorContextProjection {
                source_namespace: "relay_state.notifications".to_string(),
                schema: source_schema.arrow_schema(),
            },
            routes: Vec::new(),
        };

        let without_domain = match runtime.spawn_generator_task(&edge, &shutdown_tx, spec()) {
            Ok(_) => {
                panic!("a generator cannot bind the cadence of a domain this node does not run")
            }
            Err(error) => error,
        };
        assert!(matches!(
            without_domain.current_context(),
            GeneratorError::Start { generator, .. } if generator.as_str() == "synth_notifications"
        ));
        assert!(without_domain.frames().any(|frame| matches!(
            frame.downcast_ref::<GeneratorError>(),
            Some(GeneratorError::Cadence)
        )));

        install_unpaced_test_domain(&runtime, &edge);
        let without_gate = match runtime.spawn_generator_task(&edge, &shutdown_tx, spec()) {
            Ok(_) => panic!("a generator cannot read a source relay without its dispatch gate"),
            Err(error) => error,
        };
        assert_eq!(
            format!("{without_gate:#}"),
            "failed to start generator 'synth_notifications' in domain 'edge': source relay \
             'notifications' has no dispatch gate on this node"
        );
    }

    #[nervix_primitives::test]
    async fn departing_branch_buffers_flush_before_they_are_removed() {
        let runtime = Runtime::default();
        let domain = domain("generator_departing_flush");
        install_unpaced_test_domain(&runtime, &domain);
        let generator = named("sampler");
        let relay = named::<RelayName>("samples");
        let tracker = runtime.domain_ack_root_tracker(&domain);
        let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(4));
        let mut consumer = fanout.register_reader(&test_reader("consumer"), AckMode::Attached);
        let services = Arc::new(RelayBoundaryServices::new(
            fanout,
            &RemoteRuntimeConsumers::default(),
            None,
            RelayPartitioning::Whole,
            tracker.clone(),
        ));
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        let output = ProcessorOutput {
            relay: relay.clone(),
            construction: construction("SET value = relay_state.events.value"),
            flush_policy: Some(FlushPolicy::Each {
                interval: "60s".to_string(),
                max_batch_size: "1MiB".to_string(),
            }),
            error_arms: ErrorArms::NONE,
            parametrization: None,
        };
        let route_plan = planned_route(output, schema.clone());
        let program = compile_generator_set_program(
            &generator,
            &named("events"),
            &route_plan,
            GeneratorSetProgramSchemas {
                output: RuntimeVmSchema {
                    schema: schema.arrow_schema(),
                    sensitivity: VmSchemaSensitivity::default(),
                },
                source: RuntimeVmSchema {
                    schema: schema.arrow_schema(),
                    sensitivity: VmSchemaSensitivity::default(),
                },
                branch: None,
            },
            None,
            nervix_vm::VmSettings::default(),
        )
        .expect("generator set program must compile");
        let routes = vec![(
            GeneratorTaskRouteSpec::new(&route_plan, program, services.clone()),
            RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(60),
                max_batch_size: 1024 * 1024,
            },
        )];
        let clock = test_domain_clock(&domain);
        let snapshot = clock
            .snapshot()
            .assured("the fixture installs a running unpaced clock");
        let held = GeneratorHeldOutput::of(runtime.executor());
        let alpha = string_branch_key("tenant", "alpha");
        let beta = string_branch_key("tenant", "beta");

        let parametrizer = named::<ParametrizerName>("by_tenant");
        let alpha_key = alpha.clone().assured("tenant branch key");
        let beta_key = beta.clone().assured("tenant branch key");
        let partition = runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            Unit::partition(0),
            named("node-1"),
            [(alpha_key.clone(), 1), (beta_key.clone(), 2)],
        );
        let mut parts = GeneratorParts::new(
            &runtime,
            &domain,
            &generator,
            Unit::partition(0),
            Some(&parametrizer),
            routes.len(),
        );
        parts.follow().await;
        for branch in parts.branches().iter() {
            if branch.key == alpha {
                branch
                    .with_state(&parts, |state| {
                        for value in [10_i64, 20_i64] {
                            let (acks, _completion) = AckSet::tracked_root(tracker.clone());
                            let should_flush = state
                                .route(0)
                                .enqueue(
                                    RelayMessage {
                                        key: alpha.clone(),
                                        record: test_runtime_row([(
                                            "value".to_string(),
                                            RuntimeValue::I64(value),
                                        )]),
                                        acks,
                                    },
                                    routes[0].1,
                                    &clock,
                                    &snapshot,
                                    &held,
                                )
                                .assured("enqueueing a buffered row succeeds");
                            assert!(!should_flush);
                        }
                    })
                    .assured("alpha has a generator part");
            } else if branch.key == beta {
                branch
                    .with_state(&parts, |state| {
                        let (beta_acks, _beta_completion) = AckSet::tracked_root(tracker.clone());
                        let should_flush = state
                            .route(0)
                            .enqueue(
                                RelayMessage {
                                    key: beta.clone(),
                                    record: test_runtime_row([(
                                        "value".to_string(),
                                        RuntimeValue::I64(30),
                                    )]),
                                    acks: beta_acks,
                                },
                                routes[0].1,
                                &clock,
                                &snapshot,
                                &held,
                            )
                            .assured("enqueueing a buffered row succeeds");
                        assert!(!should_flush);
                        state.offer_source(test_runtime_row([(
                            "value".to_string(),
                            RuntimeValue::I64(30),
                        )]));
                    })
                    .assured("beta has a generator part");
            }
        }
        // Another partition takes alpha over, sharing its BranchWork count before this partition
        // removes it: follow() keeps alpha's part without a decision until its buffered rows flush.
        let destination = runtime.install_test_branch_partition_without_table(
            &domain,
            &parametrizer,
            Unit::partition(1),
            named("node-1"),
        );
        destination.replace_with_former(1, &partition, [(alpha_key.clone(), 1)]);
        partition.publish(
            2,
            [(
                alpha_key.clone(),
                1,
                nervix_interconnect::BranchDecisionKind::Remove,
            )],
        );
        let _keep_destination = destination;
        parts.follow().await;

        let branches = parts.branches();
        for branch in branches.iter() {
            let sampled = branch.with_state(&parts, |state| state.source.take());
            if sampled.flatten().is_none() {
                runtime
                    .flush_generator_branch_route_buffers(
                        &domain,
                        &generator,
                        &routes,
                        runtime.executor(),
                        &parts,
                        &branch,
                    )
                    .await;
                parts.end_moved(&branch);
            }
        }
        parts.follow().await;

        let remaining = parts.branches();
        let mut remaining_keys = Vec::new();
        let mut beta_pending = None;
        for branch in remaining.iter() {
            remaining_keys.push(branch.key.clone());
            if branch.key == beta {
                beta_pending = branch.with_state(&parts, |state| state.route(0).pending.len());
            }
        }
        assert!(
            !remaining_keys.contains(&alpha),
            "the departed branch is removed after flushing"
        );
        assert_eq!(
            beta_pending,
            Some(1),
            "the still-active branch keeps its buffered row until its own flush deadline"
        );

        let budget = Duration::from_secs(5);
        let delivered = nervix_primitives::time::timeout(budget, consumer.recv())
            .await
            .expect("the departed branch's buffered rows are delivered")
            .expect("the attached consumer stays open");
        assert_eq!(delivered.key, alpha);
        assert_eq!(delivered.batch.batch().num_rows(), 2);
        assert_eq!(
            delivered.batch.value(0, "value").expect("row 0 value"),
            Some(RuntimeValue::I64(10))
        );
        assert_eq!(
            delivered.batch.value(1, "value").expect("row 1 value"),
            Some(RuntimeValue::I64(20))
        );
        for ack in delivered.acks.iter() {
            ack.ack_success();
        }
        drop(delivered);
        assert!(
            nervix_primitives::time::timeout(Duration::from_millis(100), consumer.recv())
                .await
                .is_err(),
            "the active branch's buffered row was not flushed early"
        );
    }
}
