//! Processor program instantiation and branch-state binding.
//!
//! Layer: data plane.
//! - **Owns.** Binding each prepared processor program to one unit's branch state.
//! - **Depends on.** Typed plans, prepared engines and unit-qualified runtime state services.
//! - **Must not know.** Plexus parsing, semantic Models or placement policy.

use error_stack::{Report, ResultExt as _};

use super::{branch_runtime::BranchLaneRuntime, *};

/// Which executor handle building a branch opens the state its processors retain on.
///
/// Every opening waits for its places and its room; the opening only chooses whether anyone is told
/// while it waits.
#[derive(Clone, Debug)]
pub(super) enum RetainedStateOpening {
    /// On the node's executor, which tells no owner while an opening waits.
    OnNodeExecutor,
    /// On `Executor`, a handle that tells its owner while any opening waits for capacity: a
    /// processor task's restore, so that the task answers its commands meanwhile.
    ReportingWaits(Executor),
}

impl RetainedStateOpening {
    /// The executor every opening runs on.
    fn executor<'a>(&'a self, runtime: &'a Runtime) -> &'a Executor {
        match self {
            Self::OnNodeExecutor => runtime.executor(),
            Self::ReportingWaits(executor) => executor,
        }
    }
}

/// The branch a processor node is built for.
#[derive(Clone, Copy, Debug)]
pub(super) struct ProcessorNodeBranch<'a> {
    /// The scheduled unit that runs the branch.
    pub(super) unit: Unit,
    /// The branch's key, absent for unparametrized execution.
    pub(super) key: &'a Option<BranchKey>,
    /// The incarnation of the branch lifetime, which its retained state belongs to.
    pub(super) incarnation: u64,
    /// The generation of WASM guest state the branch started of its own, when it started one.
    /// A WASM branch runs it while its unit's generations still admit it, and every branch's
    /// generation otherwise.
    pub(super) own_wasm_generation: Option<nervix_models::WasmStateGeneration>,
    /// What the branch has in motion on this node, when a parametrizer partition decides about it.
    pub(super) work: Option<&'a BranchWork>,
}

/// Which generation of WASM guest state a branch being built runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BranchWasmGeneration {
    /// The one the branch's partition records as its own, as this node's view of the partition
    /// holds it, or every branch's.
    Recorded,
    /// The newer of the generation the unit's lifecycle or handoff already knew for this lifetime
    /// and what the branch's partition records for it.
    AtLeast(Option<nervix_models::WasmStateGeneration>),
    /// The one a coordinated reset of the branch begins, which its partition records once the
    /// reset commits.
    Begun(nervix_models::WasmStateGeneration),
}

/// Every way applying a refreshed template to a running processor, or instantiating a processor
/// for a branch, fails.
#[derive(Debug, thiserror::Error)]
pub(super) enum ProcessorTemplateError {
    #[error("dynamic processor update changed its route topology")]
    RouteTopology,
    #[error("dynamic deduplicator update changed its state keyspace")]
    DeduplicatorKeyspace,
    #[error("dynamic window processor update changed its state shape")]
    WindowStateShape,
    #[error("dynamic reorderer update changed its ordering key")]
    ReordererOrderingKey,
    #[error("dynamic correlator update changed its input sides")]
    CorrelatorInputSides,
    #[error("dynamic correlator update changed its timeout wiring")]
    CorrelatorTimeoutWiring,
    #[error("dynamic correlator update changed its key")]
    CorrelatorKey,
    #[error("dynamic inferencer update changed its inference session")]
    InferencerSession,
    #[error("dynamic WASM update changed its guest binding or limits")]
    WasmRefresh,
    #[error("dynamic processor update changed its operation kind")]
    OperationKind,
    #[error(
        "processor template targets {} '{}', not {} '{}'",
        .template_kind.as_str(),
        .template_processor.as_str(),
        .kind.as_str(),
        .processor.as_str()
    )]
    TargetMismatch {
        template_kind: ModelKind,
        template_processor: ModelName,
        kind: ModelKind,
        processor: ModelName,
    },
    #[error("dynamic {} update changed processor input topology", .kind.as_str())]
    InputTopology { kind: ModelKind },
    #[error("dynamic {} update changed materialized-state dependencies", .kind.as_str())]
    MaterializedDependencies { kind: ModelKind },
    #[error(
        "failed to open {} '{}' replicated state ({branch})",
        .kind.as_str(),
        .processor.as_str()
    )]
    ReplicatedState {
        kind: ModelKind,
        processor: ModelName,
        branch: BranchScope,
    },
    #[error(
        "failed to restore window processor '{}' state ({branch})",
        .processor.as_str()
    )]
    WindowRestore {
        processor: ModelName,
        branch: BranchScope,
    },
    #[error(
        "failed to restore the rows reorderer '{}' held ({branch})",
        .processor.as_str()
    )]
    HeldRowsRestore {
        processor: ModelName,
        branch: BranchScope,
    },
    #[error("correlator '{}' has no bound layout for its saved copies", .processor.as_str())]
    CorrelatorStateLayout { processor: ModelName },
    #[error(
        "failed to restore the waiting records of correlator '{}' ({branch})",
        .processor.as_str()
    )]
    CorrelatorRestore {
        processor: ModelName,
        branch: BranchScope,
    },
    #[error("could not bind branch domain clock")]
    BindDomainClock,
}

macro_rules! declare_processor_input_filter_kinds {
    ($($Kind:ident => $label:literal, $operation:ident;)+) => {
        #[derive(Debug, Clone, Copy)]
        pub(super) enum ProcessorInputFilterKind {
            $($Kind,)+
        }

        impl ProcessorInputFilterKind {
            pub(super) fn label(self) -> &'static str {
                match self {
                    $(Self::$Kind => $label,)+
                }
            }

            pub(super) fn error_operation(self) -> MessageErrorOperation {
                match self {
                    $(Self::$Kind => MessageErrorOperation::$operation,)+
                }
            }
        }
    };
}

declare_processor_input_filter_kinds! {
    FromWhere => "FROM WHERE", SourceWhere;
    FilterWhere => "FILTER WHERE", FilterWhere;
}

pub(super) enum MaterializedDependencyResolution {
    Ready(HashMap<String, RuntimeValue>),
    Skip,
    Wait,
}

impl RelayProcessorOutputsNode {
    pub(super) fn apply_template(
        &mut self,
        template: &RelayProcessorOutputsTemplate,
    ) -> error_stack::Result<bool, ProcessorTemplateError> {
        if self.routes.len() != template.routes.len()
            || self
                .routes
                .iter()
                .zip(&template.routes)
                .any(|(runtime, desired)| runtime.relay != desired.output_relay)
        {
            return Err(Report::new(ProcessorTemplateError::RouteTopology));
        }

        let mut changed = false;
        for (runtime, desired) in self.routes.iter_mut().zip(&template.routes) {
            changed |= runtime.construction != desired.construction
                || runtime.flush_policy != desired.flush_policy;
            runtime.construction = desired.construction.clone();
            runtime.flush_policy = desired.flush_policy;
            runtime.compiled_program = desired.compiled_program.clone();
        }
        Ok(changed)
    }
}

impl RelayProcessorOperationNode {
    pub(super) fn apply_template(
        &mut self,
        template: &RelayProcessorOperationTemplate,
    ) -> error_stack::Result<(), ProcessorTemplateError> {
        match (self, template) {
            (
                Self::Deduplicator {
                    output_routes,
                    deduplicate_on,
                    max_time,
                    compiled_key_program,
                    ..
                },
                RelayProcessorOperationTemplate::Deduplicator {
                    output_routes: desired_outputs,
                    deduplicate_on: desired_deduplicate_on,
                    max_time: desired_max_time,
                    compiled_key_program: desired_compiled_key_program,
                },
            ) => {
                if deduplicate_on != desired_deduplicate_on {
                    return Err(Report::new(ProcessorTemplateError::DeduplicatorKeyspace));
                }
                output_routes.apply_template(desired_outputs)?;
                *max_time = *desired_max_time;
                *compiled_key_program = desired_compiled_key_program.clone().map(Box::new);
                Ok(())
            }
            (
                Self::WindowProcessor {
                    output_routes,
                    width_messages,
                    step_messages,
                    width_duration,
                    step_duration,
                    aggregate,
                    plan,
                    ..
                },
                RelayProcessorOperationTemplate::WindowProcessor {
                    output_routes: desired_outputs,
                    width_messages: desired_width_messages,
                    step_messages: desired_step_messages,
                    width_duration: desired_width_duration,
                    step_duration: desired_step_duration,
                    aggregate: desired_aggregate,
                    plan: desired_plan,
                    ..
                },
            ) => {
                let same_shape = (
                    &*width_messages,
                    &*step_messages,
                    &*width_duration,
                    &*step_duration,
                    &*aggregate,
                    &*plan,
                ) == (
                    desired_width_messages,
                    desired_step_messages,
                    desired_width_duration,
                    desired_step_duration,
                    desired_aggregate,
                    desired_plan,
                );
                if !same_shape {
                    return Err(Report::new(ProcessorTemplateError::WindowStateShape));
                }
                output_routes.apply_template(desired_outputs)?;
                Ok(())
            }
            (
                Self::Reorderer {
                    output_routes,
                    order_by,
                    max_time,
                    compiled_program,
                    ..
                },
                RelayProcessorOperationTemplate::Reorderer {
                    output_routes: desired_outputs,
                    order_by: desired_order_by,
                    max_time: desired_max_time,
                    compiled_program: desired_compiled_program,
                    ..
                },
            ) => {
                if order_by != desired_order_by {
                    return Err(Report::new(ProcessorTemplateError::ReordererOrderingKey));
                }
                output_routes.apply_template(desired_outputs)?;
                *max_time = *desired_max_time;
                *compiled_program = desired_compiled_program.clone().map(Box::new);
                Ok(())
            }
            (
                Self::Correlator {
                    output_routes,
                    left_relays,
                    right_relays,
                    correlate_by,
                    match_policy,
                    max_time,
                    timeout_policy,
                    compiled_key_programs,
                    compiled_output_programs,
                    ..
                },
                RelayProcessorOperationTemplate::Correlator {
                    output_routes: desired_outputs,
                    left_relays: desired_left_relays,
                    right_relays: desired_right_relays,
                    correlate_by: desired_correlate_by,
                    match_policy: desired_match_policy,
                    max_time: desired_max_time,
                    timeout_policy: desired_timeout_policy,
                    compiled_key_programs: desired_key_programs,
                    compiled_output_programs: desired_output_programs,
                    // The branch keeps its layout: the sides, the key and the materialized
                    // dependencies it follows from never change in place.
                    state_layout: _,
                },
            ) => {
                if left_relays != desired_left_relays || right_relays != desired_right_relays {
                    return Err(Report::new(ProcessorTemplateError::CorrelatorInputSides));
                }
                if timeout_policy != desired_timeout_policy {
                    return Err(Report::new(ProcessorTemplateError::CorrelatorTimeoutWiring));
                }
                // The records waiting in the branch wait under keys the current definition
                // computed, so a changed key never applies to them in place.
                if correlate_by != desired_correlate_by {
                    return Err(Report::new(ProcessorTemplateError::CorrelatorKey));
                }
                output_routes.apply_template(desired_outputs)?;
                *match_policy = *desired_match_policy;
                *max_time = *desired_max_time;
                *compiled_key_programs = desired_key_programs.clone().map(Box::new);
                *compiled_output_programs = desired_output_programs
                    .iter()
                    .cloned()
                    .map(|program| program.map(Box::new))
                    .collect();
                Ok(())
            }
            (
                Self::Junction { output_routes },
                RelayProcessorOperationTemplate::Junction {
                    output_routes: desired_outputs,
                },
            ) => output_routes.apply_template(desired_outputs).map(|_| ()),
            (
                Self::Inferencer {
                    output_routes,
                    resource,
                    resource_version,
                    file,
                    compiled_input_program,
                    prepared,
                    ..
                },
                RelayProcessorOperationTemplate::Inferencer {
                    output_routes: desired_outputs,
                    resource: desired_resource,
                    resource_version: desired_version,
                    file: desired_file,
                    compiled_input_program: desired_program,
                    prepared: desired_prepared,
                    ..
                },
            ) => {
                let desired = desired_prepared
                    .as_ref()
                    .ok_or_else(|| Report::new(ProcessorTemplateError::InferencerSession))?;
                if resource != desired_resource
                    || resource_version != desired_version
                    || file != desired_file
                    || !prepared.same_binding(desired)
                {
                    return Err(Report::new(ProcessorTemplateError::InferencerSession));
                }
                output_routes.apply_template(desired_outputs)?;
                *compiled_input_program = desired_program.clone();
                Ok(())
            }
            (
                Self::WasmProcessor {
                    output_routes,
                    resource,
                    resource_version,
                    file,
                    limits,
                    rejected_state_policy,
                    ..
                },
                RelayProcessorOperationTemplate::WasmProcessor {
                    output_routes: desired_outputs,
                    resource: desired_resource,
                    resource_version: desired_resource_version,
                    file: desired_file,
                    limits: desired_limits,
                    rejected_state_policy: desired_rejected_state_policy,
                    ..
                },
            ) => {
                let same_binding = (&*resource, &*resource_version, &*file, &*limits)
                    == (
                        desired_resource,
                        desired_resource_version,
                        desired_file,
                        desired_limits,
                    );
                if !same_binding {
                    return Err(Report::new(ProcessorTemplateError::WasmRefresh));
                }
                output_routes.apply_template(desired_outputs)?;
                *rejected_state_policy = *desired_rejected_state_policy;
                Ok(())
            }
            _ => Err(Report::new(ProcessorTemplateError::OperationKind)),
        }
    }
}

/// The exact relay schemas one WASM guest call encodes against.
pub(super) struct WasmGuestCallSchemas {
    pub(super) input: Arc<CompiledSchema>,
    pub(super) outputs: Vec<(RelayName, Arc<CompiledSchema>)>,
}

/// Resolves the input and output relay schemas a WASM guest call needs. Returns `None` after
/// NACKing everything the branch is holding when the graph can no longer describe them.
pub(super) fn wasm_guest_call_schemas(
    branch: &BranchRuntime,
    processor: &ModelName,
    input_relays: &[RelayName],
    output_routes: &RelayProcessorOutputsNode,
    ack_map: &mut WasmAckMap,
) -> Option<WasmGuestCallSchemas> {
    let Some(input_relay) = input_relays.first() else {
        for (_, context) in std::mem::take(ack_map) {
            context.acks.no_ack(format!(
                "wasm processor '{}' has no input relays",
                processor.as_str()
            ));
        }
        return None;
    };
    let input_schema = match branch.relay_schema(input_relay) {
        Ok(schema) => schema,
        Err(error) => {
            for (_, context) in std::mem::take(ack_map) {
                context.acks.no_ack(error.to_string());
            }
            return None;
        }
    };
    let mut output_schemas = Vec::with_capacity(output_routes.routes.len());
    for output in &output_routes.routes {
        match branch.relay_schema(&output.relay) {
            Ok(schema) => output_schemas.push((output.relay.clone(), schema)),
            Err(error) => {
                for (_, context) in std::mem::take(ack_map) {
                    context.acks.no_ack(error.to_string());
                }
                return None;
            }
        }
    }
    Some(WasmGuestCallSchemas {
        input: input_schema,
        outputs: output_schemas,
    })
}

pub(super) fn wasm_instance_next_deadline(
    instance: Option<&WasmLiveInstance>,
) -> Option<Timestamp> {
    let instance = instance?;
    let mut next_deadline: Option<Timestamp> = None;
    for request in instance.guest.timeout_requests() {
        let Ok(delay_nanos) = i64::try_from(request.delay.as_nanos()) else {
            continue;
        };
        let Some(deadline) = request
            .requested_at
            .unix_nanos()
            .checked_add(delay_nanos)
            .map(Timestamp::from_unix_nanos)
        else {
            // A guest-requested delay can run past the representable timestamp range. Such a
            // request has no deadline this clock can reach, so it never becomes the next one.
            continue;
        };
        next_deadline = match next_deadline {
            Some(current) => Some(current.min(deadline)),
            None => Some(deadline),
        };
    }
    next_deadline
}

/// What a starting branch of a reorderer holds: the rows of its newest copy, or nothing.
struct StartedHeldRows {
    /// What each output route holds, in the order of the routes.
    output_buffers: Vec<ReordererOutputBuffer>,
    /// The arrival sequence the branch's next row takes.
    arrival_sequence: u64,
    held_copy: HeldRowsCopy,
}

/// What a starting branch of a correlator keeps waiting: the records of its newest copy, or none.
struct StartedWaitingRecords {
    state: CorrelatorBranchState,
    publisher: WaitingRecordsPublisher,
}

impl RelayProcessorTemplate {
    /// An output route whose pending batches count in `held`, the line for route and collect
    /// buffers.
    pub(super) fn instantiate_output(
        output: &RelayProcessorOutputTemplate,
        held: &super::held_batches::HeldBatchLine,
    ) -> RelayProcessorOutputNode {
        RelayProcessorOutputNode {
            relay: output.output_relay.clone(),
            construction: output.construction.clone(),
            flush_policy: output.flush_policy,
            pending: Vec::new(),
            flush_timer: BranchBufferTimer::default(),
            compiled_program: output.compiled_program.clone(),
            held: held.buffer(),
        }
    }

    pub(super) fn instantiate_outputs(
        outputs: &RelayProcessorOutputsTemplate,
        held: &super::held_batches::HeldBatchLine,
    ) -> RelayProcessorOutputsNode {
        RelayProcessorOutputsNode {
            routes: outputs
                .routes
                .iter()
                .map(|output| Self::instantiate_output(output, held))
                .collect(),
        }
    }

    /// Start what `branch` of a reorderer holds: the rows of its newest copy, each in the route of
    /// `routes` that held it, or nothing.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the rows a branch held are opened once, as the branch is created"
        )
    )]
    async fn start_held_rows(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        branch: ProcessorNodeBranch<'_>,
        held_schemas: &Arc<HeldRowSchemas>,
        executor: &Executor,
        routes: &mut [RelayProcessorOutputNode],
    ) -> error_stack::Result<StartedHeldRows, ProcessorTemplateError> {
        // Held rows belong to a reorderer's branch, which runs no WASM guest.
        let ProcessorNodeBranch {
            unit,
            key,
            incarnation,
            own_wasm_generation: _,
            work,
        } = branch;
        let context = || ProcessorTemplateError::HeldRowsRestore {
            processor: self.processor.clone(),
            branch: BranchScope::from(key),
        };
        let placement = runtime
            .run_state_placement_for_unit(
                domain,
                RuntimeStateKind::Reorderer,
                self.kind,
                &self.processor,
                unit,
                key.clone(),
            )
            .change_context_lazy(context)?;
        let publication = runtime
            .replicated_reorderer_state(placement, held_schemas, executor)
            .await
            .change_context_lazy(context)?;
        let (mut held_copy, continued) =
            HeldRowsCopy::open(publication, held_schemas.clone(), incarnation);
        let line = super::state_memory::line(executor);
        let mut output_buffers = Vec::with_capacity(routes.len());
        for _ in routes.iter() {
            output_buffers.push(ReordererOutputBuffer::counted(&line));
        }
        let mut arrival_sequence = 0;
        if let Some(continued) = continued {
            let clock = runtime
                .bind_domain_clock(domain)
                .change_context(ProcessorTemplateError::BindDomainClock)?;
            let snapshot = clock
                .snapshot()
                .change_context(ProcessorTemplateError::BindDomainClock)?;
            let target = ResumedRowTarget {
                key,
                clock: &clock,
                snapshot: &snapshot,
                roots: &NewRowRoots::new(runtime.domain_ack_root_tracker(domain), work.cloned()),
                routes,
                buffers: &mut output_buffers,
            };
            arrival_sequence = held_copy
                .resume(continued, target)
                .await
                .change_context_lazy(context)?;
        }
        Ok(StartedHeldRows {
            output_buffers,
            arrival_sequence,
            held_copy,
        })
    }

    /// Start what `branch` of a correlator keeps waiting: the records of its newest copy, in the
    /// order they arrived, or none.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the records a branch kept waiting are opened once, as the branch is created"
        )
    )]
    async fn start_waiting_records(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        branch: ProcessorNodeBranch<'_>,
        layout: Option<&Arc<CorrelatorStateLayout>>,
        executor: &Executor,
    ) -> error_stack::Result<StartedWaitingRecords, ProcessorTemplateError> {
        let ProcessorNodeBranch {
            unit,
            key,
            incarnation,
            own_wasm_generation: _,
            work,
        } = branch;
        let layout = layout.ok_or_else(|| {
            Report::new(ProcessorTemplateError::CorrelatorStateLayout {
                processor: self.processor.clone(),
            })
        })?;
        let context = || ProcessorTemplateError::CorrelatorRestore {
            processor: self.processor.clone(),
            branch: BranchScope::from(key),
        };
        let placement = runtime
            .run_state_placement_for_unit(
                domain,
                RuntimeStateKind::Correlator,
                self.kind,
                &self.processor,
                unit,
                key.clone(),
            )
            .change_context_lazy(context)?;
        let opened = runtime
            .replicated_correlator_state(placement)
            .await
            .change_context_lazy(context)?;
        let mut state = CorrelatorBranchState::counted(&super::state_memory::line(executor));
        let clock = runtime
            .bind_domain_clock(domain)
            .change_context(ProcessorTemplateError::BindDomainClock)?;
        let publisher = WaitingRecordsPublisher::restore(
            opened.state,
            layout.clone(),
            incarnation,
            &mut state,
            &NewRowRoots::new(runtime.domain_ack_root_tracker(domain), work.cloned()),
            &clock,
            executor,
        )
        .await
        .change_context_lazy(context)?;
        // The records wait in the branch now, so nothing reads the copy's bytes any more.
        drop(opened.charge);
        Ok(StartedWaitingRecords { state, publisher })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub(super) async fn instantiate(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        branch: ProcessorNodeBranch<'_>,
        revision: &ProcessorPlanRevision,
        opening: &RetainedStateOpening,
    ) -> error_stack::Result<RelayProcessorNode, ProcessorTemplateError> {
        let ProcessorNodeBranch {
            unit,
            key,
            incarnation,
            own_wasm_generation,
            work,
        } = branch;
        // What the branch opens and keeps counts for its unit.
        let entity = DomainNodeRef::node_in(domain.clone(), self.kind, self.processor.clone());
        let memory = runtime.unit_memory(&DomainNodeUnitRef::new(entity, unit));
        let executor = opening.executor(runtime).counting_for(&memory);
        let held_buffers = executor
            .held_memory()
            .line(nervix_models::HeldMemoryHolder::Buffers);
        let held_outputs = super::held_batches::HeldBatchLine::of(
            &executor,
            nervix_models::HeldMemoryHolder::Buffers,
        );
        Ok(RelayProcessorNode {
            unit,
            kind: self.kind,
            processor: self.processor.clone(),
            input_relays: self.input_relays.clone(),
            input_collectors: self
                .input_collect_policies
                .iter()
                .map(|(relay, policy)| {
                    (
                        relay.clone(),
                        RuntimeInputCollector::new(*policy, &held_buffers),
                    )
                })
                .collect(),
            from_where: self.from_where.clone(),
            compiled_from_where: self.compiled_from_where.clone(),
            filter_where: self.filter_where.clone(),
            materialized_state: self.materialized_state.clone(),
            pending_materialized: VecDeque::new(),
            compiled_filter_where: self.compiled_filter_where.clone(),
            operation: match &self.operation {
                RelayProcessorOperationTemplate::Deduplicator {
                    output_routes,
                    deduplicate_on,
                    max_time,
                    compiled_key_program,
                } => {
                    let placement = runtime
                        .run_state_placement_for_unit(
                            domain,
                            RuntimeStateKind::Deduplicator,
                            self.kind,
                            &self.processor,
                            unit,
                            key.clone(),
                        )
                        .change_context_lazy(|| ProcessorTemplateError::ReplicatedState {
                            kind: self.kind,
                            processor: self.processor.clone(),
                            branch: BranchScope::from(key),
                        })?;
                    // A copy a transfer left is read whole under one charge of its exact
                    // length, which waits for room before the read starts and covers the copy
                    // until it is decoded.
                    let resumed = runtime
                        .read_transferred_copy(&placement)
                        .await
                        .change_context_lazy(|| ProcessorTemplateError::ReplicatedState {
                            kind: self.kind,
                            processor: self.processor.clone(),
                            branch: BranchScope::from(key),
                        })?;
                    let (resumed, charge) = ResumedCopy::into_parts(resumed);
                    let state = runtime
                        .resumed_deduplicator_state(placement, resumed)
                        .change_context_lazy(|| ProcessorTemplateError::ReplicatedState {
                            kind: self.kind,
                            processor: self.processor.clone(),
                            branch: BranchScope::from(key),
                        })?;
                    drop(charge);
                    RelayProcessorOperationNode::Deduplicator {
                        output_routes: Self::instantiate_outputs(output_routes, &held_outputs),
                        deduplicate_on: deduplicate_on.clone(),
                        max_time: *max_time,
                        compiled_key_program: compiled_key_program.clone().map(Box::new),
                        keyspace: ReplicatedDeduplicatorState::keyspace(&state, incarnation),
                    }
                }
                RelayProcessorOperationTemplate::WindowProcessor {
                    output_routes,
                    input_schema,
                    width_messages,
                    step_messages,
                    width_duration,
                    step_duration,
                    aggregate,
                    plan,
                    compiled_aggregates,
                } => {
                    let placement = runtime
                        .run_state_placement_for_unit(
                            domain,
                            RuntimeStateKind::WindowProcessor,
                            self.kind,
                            &self.processor,
                            unit,
                            key.clone(),
                        )
                        .change_context_lazy(|| ProcessorTemplateError::ReplicatedState {
                            kind: self.kind,
                            processor: self.processor.clone(),
                            branch: BranchScope::from(key),
                        })?;
                    let resumed = runtime
                        .read_transferred_copy(&placement)
                        .await
                        .change_context_lazy(|| ProcessorTemplateError::ReplicatedState {
                            kind: self.kind,
                            processor: self.processor.clone(),
                            branch: BranchScope::from(key),
                        })?;
                    let (resumed, charge) = ResumedCopy::into_parts(resumed);
                    let replicated_state = runtime
                        .resumed_window_processor_state(placement, resumed)
                        .change_context_lazy(|| ProcessorTemplateError::ReplicatedState {
                            kind: self.kind,
                            processor: self.processor.clone(),
                            branch: BranchScope::from(key),
                        })?;
                    let restored = replicated_state
                        .restore_state(plan, input_schema, incarnation, &executor)
                        .await
                        .change_context_lazy(|| ProcessorTemplateError::WindowRestore {
                            processor: self.processor.clone(),
                            branch: BranchScope::from(key),
                        })?;
                    drop(charge);
                    RelayProcessorOperationNode::WindowProcessor {
                        output_routes: Self::instantiate_outputs(output_routes, &held_outputs),
                        width_messages: *width_messages,
                        step_messages: *step_messages,
                        width_duration: *width_duration,
                        step_duration: *step_duration,
                        aggregate: aggregate.clone(),
                        plan: plan.clone(),
                        compiled_aggregates: compiled_aggregates.clone(),
                        state: restored.state.account(replicated_state.held_state.as_ref()),
                        replicated_state,
                        // The branch resolves where its results start their roots once, here.
                        result_roots: NewRowRoots::new(
                            runtime.domain_ack_root_tracker(domain),
                            work.cloned(),
                        ),
                        continued_from: restored.continued_from,
                    }
                }
                RelayProcessorOperationTemplate::Reorderer {
                    output_routes,
                    order_by,
                    held_schemas,
                    max_time,
                    compiled_program,
                } => {
                    let mut output_routes = Self::instantiate_outputs(output_routes, &held_outputs);
                    let held = self
                        .start_held_rows(
                            runtime,
                            domain,
                            branch,
                            held_schemas,
                            &executor,
                            &mut output_routes.routes,
                        )
                        .await?;
                    RelayProcessorOperationNode::Reorderer {
                        output_routes,
                        order_by: order_by.clone(),
                        max_time: *max_time,
                        compiled_program: compiled_program.clone().map(Box::new),
                        output_buffers: held.output_buffers,
                        arrival_sequence: held.arrival_sequence,
                        held_copy: held.held_copy,
                    }
                }
                RelayProcessorOperationTemplate::Correlator {
                    output_routes,
                    left_relays,
                    right_relays,
                    correlate_by,
                    match_policy,
                    max_time,
                    timeout_policy,
                    compiled_key_programs,
                    compiled_output_programs,
                    state_layout,
                } => {
                    let started = self
                        .start_waiting_records(
                            runtime,
                            domain,
                            branch,
                            state_layout.as_ref(),
                            &executor,
                        )
                        .await?;
                    let output_routes = Self::instantiate_outputs(output_routes, &held_outputs);
                    RelayProcessorOperationNode::Correlator {
                        output_routes,
                        left_relays: left_relays.clone(),
                        right_relays: right_relays.clone(),
                        correlate_by: correlate_by.clone(),
                        match_policy: *match_policy,
                        max_time: *max_time,
                        timeout_policy: timeout_policy.clone(),
                        compiled_key_programs: compiled_key_programs.clone().map(Box::new),
                        compiled_output_programs: compiled_output_programs
                            .iter()
                            .cloned()
                            .map(|program| program.map(Box::new))
                            .collect(),
                        state: Box::new(started.state),
                        publisher: started.publisher,
                    }
                }
                RelayProcessorOperationTemplate::Junction { output_routes } => {
                    RelayProcessorOperationNode::Junction {
                        output_routes: Self::instantiate_outputs(output_routes, &held_outputs),
                    }
                }
                RelayProcessorOperationTemplate::Inferencer {
                    output_routes,
                    resource,
                    resource_version,
                    file,
                    compiled_input_program,
                    prepared,
                    ..
                } => {
                    let prepared = prepared
                        .as_ref()
                        .ok_or_else(|| Report::new(ProcessorTemplateError::InferencerSession))?;
                    let metrics = runtime.inferencer_state_metrics(domain, &self.processor, unit);
                    let carried = match &prepared.state {
                        Some(state) => {
                            let context = || ProcessorTemplateError::ReplicatedState {
                                kind: self.kind,
                                processor: self.processor.clone(),
                                branch: BranchScope::from(key),
                            };
                            let placement = runtime
                                .run_state_placement_for_unit(
                                    domain,
                                    RuntimeStateKind::Inferencer,
                                    self.kind,
                                    &self.processor,
                                    unit,
                                    key.clone(),
                                )
                                .change_context_lazy(context)?;
                            let publication = runtime
                                .replicated_inferencer_state(placement, &state.plan, &executor)
                                .await
                                .change_context_lazy(context)?;
                            let snapshot_bytes =
                                state.plan.snapshot_bytes().change_context_lazy(context)?;
                            Some(inferencer::CarriedState::restore(
                                publication,
                                state,
                                incarnation,
                                snapshot_bytes,
                                metrics.clone(),
                            ))
                        }
                        None => None,
                    };
                    RelayProcessorOperationNode::Inferencer {
                        output_routes: Self::instantiate_outputs(output_routes, &held_outputs),
                        resource: resource.clone(),
                        resource_version: *resource_version,
                        file: file.clone(),
                        compiled_input_program: compiled_input_program.clone(),
                        prepared: prepared.clone(),
                        session: Box::new(inferencer::InferenceSession::new(carried, metrics)),
                    }
                }
                RelayProcessorOperationTemplate::WasmProcessor {
                    output_routes,
                    resource,
                    resource_version,
                    file,
                    limits,
                    rejected_state_policy,
                    compiled,
                } => {
                    let placement = runtime
                        .run_wasm_state_placement_for_branch(
                            domain,
                            &self.processor,
                            unit,
                            key.clone(),
                            own_wasm_generation,
                        )
                        .change_context_lazy(|| ProcessorTemplateError::ReplicatedState {
                            kind: self.kind,
                            processor: self.processor.clone(),
                            branch: BranchScope::from(key),
                        })?;
                    let resumed = runtime
                        .read_guest_copy(&placement)
                        .await
                        .change_context_lazy(|| ProcessorTemplateError::ReplicatedState {
                            kind: self.kind,
                            processor: self.processor.clone(),
                            branch: BranchScope::from(key),
                        })?;
                    let (resumed, charge) = ResumedCopy::into_parts(resumed);
                    let replicated_state = runtime
                        .resumed_wasm_processor_state(placement, resumed)
                        .change_context_lazy(|| ProcessorTemplateError::ReplicatedState {
                            kind: self.kind,
                            processor: self.processor.clone(),
                            branch: BranchScope::from(key),
                        })?;
                    drop(charge);
                    RelayProcessorOperationNode::WasmProcessor {
                        output_routes: Self::instantiate_outputs(output_routes, &held_outputs),
                        resource: resource.clone(),
                        resource_version: *resource_version,
                        file: file.clone(),
                        limits: *limits,
                        rejected_state_policy: *rejected_state_policy,
                        compiled: compiled.clone(),
                        instance: None,
                        replicated_state,
                        lifetime: nervix_branches::BranchLifetime::new(
                            key.as_ref().map(|_| incarnation),
                        ),
                        ack_map: WasmHeldInputs::new(
                            self.processor.clone(),
                            BranchScope::from(key),
                        ),
                        next_ack_token: 1,
                        pending: Vec::new(),
                        // The branch resolves where its guest's rows without input start their
                        // roots once, here.
                        result_roots: NewRowRoots::new(
                            runtime.domain_ack_root_tracker(domain),
                            work.cloned(),
                        ),
                        state_reset: WasmGuestStateResetFence::Open,
                        failed_timeout_revision: None,
                    }
                }
            },
            applied_revision: revision.clone(),
            remote_ack_timing: runtime.remote_ack_timing().clone(),
            held_buffers,
        })
    }
}

impl BranchTemplate {
    /// The generation of guest state a WASM processor's branch of `key` started of its own, as
    /// `wasm_generation` chooses it. `None` for every other kind of processor and for
    /// unparametrized execution, which run every branch's generation.
    fn own_wasm_generation(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        key: &Option<BranchKey>,
        incarnation: u64,
        wasm_generation: BranchWasmGeneration,
    ) -> Option<nervix_models::WasmStateGeneration> {
        if self.owner.node.kind != ModelKind::WasmProcessor {
            return None;
        }
        match wasm_generation {
            BranchWasmGeneration::Begun(generation) => Some(generation),
            BranchWasmGeneration::Recorded => {
                self.recorded_own_wasm_generation(runtime, domain, key, incarnation)
            }
            BranchWasmGeneration::AtLeast(known) => {
                known.max(self.recorded_own_wasm_generation(runtime, domain, key, incarnation))
            }
        }
    }

    fn recorded_own_wasm_generation(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        key: &Option<BranchKey>,
        incarnation: u64,
    ) -> Option<nervix_models::WasmStateGeneration> {
        let (Some(parametrizer), Some(key)) = (self.parametrizer.as_ref(), key.as_ref()) else {
            return None;
        };
        runtime.recorded_branch_wasm_generation(
            domain,
            parametrizer,
            self.owner.unit,
            key,
            incarnation,
            &ModelName::from(&self.owner.node.identifier),
        )
    }

    /// Prepare every inferencer's shared definition: its output schema and, for an inferencer
    /// that declares `STATE`, the initial generation every new branch starts from.
    pub(super) async fn prepare_inferencers(
        &mut self,
        executor: &nervix_execution::Executor,
        udfs: Option<&UdfExecutor>,
        vm_settings: nervix_vm::VmSettings,
    ) -> error_stack::Result<(), planning::PlanningError> {
        for processor in self.processors.values_mut() {
            nervix_primitives::task::consume_budget().await;
            if let RelayProcessorOperationTemplate::Inferencer {
                inputs,
                output_schema,
                mode,
                working_memory,
                state,
                prepared,
                ..
            } = &mut processor.operation
            {
                *prepared = Some(Arc::new(
                    inferencer::PreparedInference::prepare(
                        executor,
                        inferencer::PreparedInferenceInit {
                            inputs,
                            outputs: output_schema,
                            mode: *mode,
                            working_memory: *working_memory,
                            state: state.as_ref(),
                            udfs,
                            vm_settings,
                        },
                    )
                    .await
                    .change_context_lazy(|| {
                        planning::PlanningError::PrepareInferencer {
                            node: processor.processor.clone(),
                        }
                    })?,
                ));
            }
        }
        Ok(())
    }

    pub(super) async fn prepare_wasm_processors(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
    ) -> error_stack::Result<(), WasmInstanceError> {
        for processor in self.processors.values_mut() {
            nervix_primitives::task::consume_budget().await;
            if let RelayProcessorOperationTemplate::WasmProcessor {
                resource,
                resource_version,
                file,
                compiled,
                ..
            } = &mut processor.operation
            {
                *compiled = Some(
                    runtime
                        .compile_wasm_processor_module(
                            domain,
                            &processor.processor,
                            resource,
                            *resource_version,
                            file,
                        )
                        .await?,
                );
            }
        }
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub(super) async fn instantiate(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        key: Option<BranchKey>,
        incarnation: u64,
        wasm_generation: BranchWasmGeneration,
        opening: &RetainedStateOpening,
    ) -> error_stack::Result<BranchLaneRuntime, ProcessorTemplateError> {
        let own_wasm_generation =
            self.own_wasm_generation(runtime, domain, &key, incarnation, wasm_generation);
        let delivery_lifetime = CancellationToken::new();
        // Unparametrized execution runs outside every branch, so its relays have no lifetime either.
        let branch_incarnation = if key.is_some() {
            Some(incarnation)
        } else {
            None
        };
        // The branch's work, its deliveries to other nodes included, reserves through its unit's
        // executor, bound to the unit's quiesce scope.
        let executor =
            runtime.unit_executor(&runtime.unit_quiesce_counters(domain, self.owner.clone()));
        let relays = self
            .relays
            .iter()
            .map(|(relay, template)| {
                (
                    relay.clone(),
                    ConcreteRelayRuntime::new(ConcreteRelayRuntimeBuild {
                        runtime: runtime.clone(),
                        domain: domain.clone(),
                        relay: relay.clone(),
                        services: template.services.clone(),
                        key: key.clone(),
                        incarnation: branch_incarnation,
                        delivery_lifetime: delivery_lifetime.clone(),
                    }),
                )
            })
            .collect::<HashMap<_, _>>();
        // Branch-local materialized states are opened as their relays first materialize a batch,
        // because opening a persisted snapshot is admitted, charged work that this synchronous
        // instantiation cannot wait for.
        let materialized_states = HashMap::default();
        // The branch resolves its count of messages in motion on this node once, here.
        let work = match (&self.parametrizer, &key) {
            (Some(parametrizer), Some(key)) => {
                runtime.branch_work_of_part(domain, parametrizer, key, incarnation)
            }
            (None, _) | (_, None) => None,
        };
        let mut processors = HashMap::default();
        for (processor, template) in &self.processors {
            nervix_primitives::task::consume_budget().await;
            let node = template
                .instantiate(
                    runtime,
                    domain,
                    ProcessorNodeBranch {
                        unit: self.owner.unit,
                        key: &key,
                        incarnation,
                        own_wasm_generation,
                        work: work.as_ref(),
                    },
                    &self.revision,
                    opening,
                )
                .await?;
            processors.insert(processor.clone(), Box::new(node));
        }
        let dispatcher = runtime.inner.remote_dispatcher.load();
        let physical_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        // Unparametrized execution has no per-branch series: it records only the node's own.
        let branch = key.as_ref().map(BranchKey::fingerprint);
        // Only entrypoints (ingestors and reingestors) dispatch through `BranchRuntime::dispatch`
        // and record on `metrics.source`; processors record on `processor_inputs` and
        // `processor_outputs`, so skipping `source_metrics` avoids four unused series per branch.
        let source_metrics = matches!(
            self.owner.node.kind,
            ModelKind::Ingestor | ModelKind::Reingestor
        )
        .then(|| {
            runtime
                .inner
                .metrics
                .resolve_node_batch_metrics(NodeBatchMetricsSpec {
                    unit: self.owner.unit,
                    domain,
                    kind: self.owner.node.kind,
                    node: &ModelName::from(&self.owner.node.identifier),
                    relay: &self.root_relay,
                    physical_node_id,
                    direction: "sent",
                    branch,
                })
        });
        let source_input_metrics = match branch {
            Some(branch) if self.owner.node.kind == ModelKind::Ingestor => {
                Some(runtime.inner.metrics.resolve_unit_branch_message_metrics(
                    domain,
                    &self.owner,
                    physical_node_id,
                    "received",
                    branch,
                ))
            }
            _ => None,
        };
        let processor_inputs = processors
            .iter()
            .map(|(identifier, processor)| {
                let inputs = processor
                    .input_relays
                    .iter()
                    .map(|relay| {
                        let metrics = runtime.inner.metrics.resolve_unit_node_input_metrics(
                            NodeBatchMetricsSpec {
                                unit: self.owner.unit,
                                domain,
                                kind: processor.kind,
                                node: &processor.processor,
                                relay,
                                physical_node_id,
                                branch,
                                direction: "received",
                            },
                        );
                        (relay.clone(), metrics)
                    })
                    .collect();
                (identifier.clone(), inputs)
            })
            .collect();
        // A processor's sent series cover every relay it sends to, a correlator's timeout relays
        // included, so dispatching a timed-out record finds its series like a route's batch does.
        let processor_outputs = processors
            .iter()
            .map(|(identifier, processor)| {
                let outputs = processor
                    .operation
                    .sent_relays()
                    .into_iter()
                    .map(|relay| {
                        let metrics = runtime.inner.metrics.resolve_node_batch_metrics(
                            NodeBatchMetricsSpec {
                                unit: self.owner.unit,
                                domain,
                                kind: processor.kind,
                                node: &processor.processor,
                                relay,
                                physical_node_id,
                                direction: "sent",
                                branch,
                            },
                        );
                        (relay.clone(), metrics)
                    })
                    .collect();
                (identifier.clone(), outputs)
            })
            .collect();
        let domain_clock = runtime
            .bind_domain_clock(domain)
            .change_context(ProcessorTemplateError::BindDomainClock)?;
        let mut processor_dirty = HashMap::default();
        for (identifier, processor) in &processors {
            processor_dirty.insert(
                identifier.clone(),
                runtime.branch_metrics_mark(domain, processor.kind, &processor.processor),
            );
        }
        let mut branch_runtime = BranchRuntime {
            key,
            work,
            remote_ack_timing: runtime.remote_ack_timing().clone(),
            executor,
            unit_tenure: None,
            runtime: runtime.clone(),
            domain: domain.clone(),
            routing: runtime.domain_routing_cache(domain),
            routing_snapshot: None,
            domain_clock,
            owner: self.owner.clone(),
            root_relay: self.root_relay.clone(),
            relays,
            materialized_states,
            relay_state_epoch: None,
            processors,
            metrics: BranchRuntimeMetrics {
                source_dirty: runtime.unit_branch_metrics_mark(domain, &self.owner),
                processor_dirty,
                source: source_metrics,
                source_input: source_input_metrics,
                processor_inputs,
                processor_outputs,
            },
            _held: None,
        };
        branch_runtime.attach_held_memory();
        let state = Mutex::new(branch_runtime);
        Ok(BranchLaneRuntime {
            delivery_lifetime,
            state,
        })
    }
}

#[cfg(test)]
#[path = "branch_lane_channel_tests.rs"]
mod branch_lane_channel_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use ahash::HashMap;
    use nervix_models::{
        ModelKind, ModelName, NodeRef, NodeUnitRef, ParseAsType, RelayName, ResourceName,
        WasmProcessorLimits, WasmRejectedStatePolicy,
    };
    use nervix_primitives::time::timeout;
    use nonzero_ext::nonzero;

    use super::*;

    #[nervix_primitives::test]
    async fn processor_template_refresh_is_not_junction_specific() {
        let runtime = Runtime::default();
        let domain = domain("default");
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::Deduplicator,
            named::<ModelName>("deduplicate_events"),
        );
        let input = named::<RelayName>("events");
        let output = named::<RelayName>("unique_events");
        let processor = named::<ModelName>("deduplicate_events");
        let collect_policy = RuntimeInputCollectPolicy {
            interval: Duration::from_secs(1),
            max_batch_size: Some(1024),
        };
        let template = RelayProcessorTemplate {
            kind: ModelKind::Deduplicator,
            processor: processor.clone(),
            input_relays: vec![input.clone()],
            input_collect_policies: [(input.clone(), collect_policy)].into_iter().collect(),
            from_where: HashMap::default(),
            compiled_from_where: HashMap::default(),
            filter_where: None,
            compiled_filter_where: HashMap::default(),
            materialized_state: Vec::new(),
            operation: RelayProcessorOperationTemplate::Deduplicator {
                output_routes: RelayProcessorOutputsTemplate {
                    routes: vec![RelayProcessorOutputTemplate {
                        output_relay: output,
                        construction: nervix_models::RouteConstruction::default(),
                        flush_policy: Some(RuntimeFlushPolicy::Immediate {
                            minimum: nervix_models::DataPlaneSettings::default()
                                .immediate_flush_minimum(),
                        }),
                        compiled_program: None,
                    }],
                },
                deduplicate_on: test_inherited_key_plan("event_id", ParseAsType::I64),
                max_time: Duration::from_secs(600),
                compiled_key_program: None,
            },
        };
        let revision = ProcessorPlanRevision::new();
        let mut node = template
            .instantiate(
                &runtime,
                &domain,
                ProcessorNodeBranch {
                    unit: Unit::SINGLE,
                    key: &None,
                    incarnation: 1,
                    own_wasm_generation: None,
                    work: None,
                },
                &revision,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .expect("deduplicator template must instantiate");

        let mut desired = template.clone();
        desired.filter_where = Some(expression("input.event_id > 0"));
        desired.input_collect_policies.insert(
            input.clone(),
            RuntimeInputCollectPolicy {
                interval: Duration::from_secs(2),
                max_batch_size: None,
            },
        );
        let RelayProcessorOperationTemplate::Deduplicator { max_time, .. } = &mut desired.operation
        else {
            panic!("test template must remain a deduplicator");
        };
        *max_time = Duration::from_secs(30);

        node.apply_node_template(desired)
            .expect("non-junction dynamic template fields must refresh in place");
        assert_eq!(node.filter_where, Some(expression("input.event_id > 0")));
        assert_eq!(
            node.input_collectors
                .get(&input)
                .expect("collector must remain installed")
                .policy()
                .interval,
            Duration::from_secs(2)
        );
        let RelayProcessorOperationNode::Deduplicator { max_time, .. } = &node.operation else {
            panic!("runtime node must remain a deduplicator");
        };
        assert_eq!(*max_time, Duration::from_secs(30));

        let mut incompatible = template;
        let RelayProcessorOperationTemplate::Deduplicator { deduplicate_on, .. } =
            &mut incompatible.operation
        else {
            panic!("test template must remain a deduplicator");
        };
        deduplicate_on.declaration =
            test_key_declaration("test_key", "SET event_id = input.other_id");
        let error = node
            .apply_node_template(incompatible)
            .expect_err("a keyspace change must not hot-refresh");
        assert_eq!(
            error.current_context().to_string(),
            "dynamic deduplicator update changed its state keyspace"
        );
    }

    /// The WASM processor every branch test below runs, whose state identity `runtime` publishes
    /// for `domain`. Its branches hold no guest until work arrives, which is all these tests need.
    fn wasm_test_template(runtime: &Runtime, domain: &DomainName) -> RelayProcessorTemplate {
        let processor = named::<ModelName>("transform_events");
        publish_state_identity(runtime, domain, ModelKind::WasmProcessor, processor.clone());
        RelayProcessorTemplate {
            kind: ModelKind::WasmProcessor,
            processor,
            input_relays: vec![named::<RelayName>("events")],
            input_collect_policies: HashMap::default(),
            from_where: HashMap::default(),
            compiled_from_where: HashMap::default(),
            filter_where: None,
            compiled_filter_where: HashMap::default(),
            materialized_state: Vec::new(),
            operation: RelayProcessorOperationTemplate::WasmProcessor {
                output_routes: RelayProcessorOutputsTemplate {
                    routes: vec![RelayProcessorOutputTemplate {
                        output_relay: named("transformed_events"),
                        construction: nervix_models::RouteConstruction::default(),
                        flush_policy: Some(RuntimeFlushPolicy::Immediate {
                            minimum: nervix_models::DataPlaneSettings::default()
                                .immediate_flush_minimum(),
                        }),
                        compiled_program: None,
                    }],
                },
                resource: named::<ResourceName>("event_transform"),
                resource_version: 1,
                file: "processors/event_transform.wasm".to_string(),
                limits: WasmProcessorLimits {
                    max_fuel: nonzero!(1_000_000u64),
                    max_memory_bytes: nonzero!(1_048_576u64),
                    max_table_elements: 4_096,
                },
                rejected_state_policy: WasmRejectedStatePolicy::Preserve,
                compiled: None,
            },
        }
    }

    async fn instantiate_wasm_test_node(
        runtime: &Runtime,
        domain: &DomainName,
        template: &RelayProcessorTemplate,
    ) -> RelayProcessorNode {
        template
            .instantiate(
                runtime,
                domain,
                ProcessorNodeBranch {
                    unit: Unit::SINGLE,
                    key: &None,
                    incarnation: 1,
                    own_wasm_generation: None,
                    work: None,
                },
                &ProcessorPlanRevision::new(),
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .assured("the test publishes the WASM processor state identity before instantiation")
    }

    /// What every held input of the test processor's unparametrized branch is answered with when the
    /// branch ends.
    const HELD_INPUT_ENDED: &str = "wasm processor 'transform_events' unparametrized ended while \
                                    its guest still held the input";

    /// Hands the branch's guest two inputs it keeps undecided, acknowledged by `acks` in order.
    async fn hold_wasm_inputs(node: &mut RelayProcessorNode, acks: [AckSet; 2]) {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (_, mut inputs) = wasm_input_for_values(&schema, &[1, 2]).await;
        for (token, acks) in (1..).zip(acks) {
            inputs
                .get_mut(&token)
                .assured("the envelope issues one token per value, from 1")
                .acks = acks;
        }
        let RelayProcessorOperationNode::WasmProcessor { ack_map, .. } = &mut node.operation else {
            panic!("the test template instantiates a WASM processor");
        };
        ack_map.extend(inputs);
    }

    /// Only a WASM branch's live guest instance can decide an input its guest holds, so the end of
    /// the branch answers every such input as not processed, at once and with the reason, even
    /// while another holder still keeps a share of the input's acknowledgement.
    #[nervix_primitives::test]
    async fn an_ending_wasm_branch_answers_each_input_its_guest_still_holds_at_once() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let template = wasm_test_template(&runtime, &domain);
        let mut node = instantiate_wasm_test_node(&runtime, &domain, &template).await;
        let (first, first_outcome) = AckSet::root();
        let other_holder = first.attached();
        let (second, second_outcome) = AckSet::root();
        hold_wasm_inputs(&mut node, [first, second]).await;

        drop(node);

        let ended = AckOutcome::NoAck(HELD_INPUT_ENDED.to_string());
        assert_eq!(
            timeout(Duration::from_secs(5), first_outcome.wait())
                .await
                .expect(
                    "the branch's end answers a held input without waiting for its other holder"
                ),
            ended
        );
        assert_eq!(
            timeout(Duration::from_secs(5), second_outcome.wait())
                .await
                .expect("the branch's end answers every input its guest held"),
            ended
        );
        other_holder.ack_success();
    }

    /// A guest can keep an input until another one arrives, and a resting unit can have left that other
    /// one. So a paused domain's drain learns of an input that its source waits for, on the two
    /// courses the unit can be on meanwhile. On every other course nobody asks, and the answer costs a
    /// look at each input the guest holds.
    #[nervix_primitives::test]
    async fn a_wasm_branch_shows_the_undecided_input_of_a_source_only_while_its_domain_drains() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let template = wasm_test_template(&runtime, &domain);
        let mut node = instantiate_wasm_test_node(&runtime, &domain, &template).await;
        let draining = [UnitCourse::Rests, UnitCourse::Ends];
        let otherwise = [
            UnitCourse::RunsOn,
            UnitCourse::Replaced,
            UnitCourse::HandedOver,
            UnitCourse::Dropped,
        ];

        hold_wasm_inputs(&mut node, [AckSet::empty(), AckSet::empty()]).await;
        for course in draining {
            assert!(
                !node.operation.holds_waiting_record(course),
                "nobody waits for the inputs of a DETACHED consumer: {course:?}"
            );
        }

        let (acks, _source) = AckSet::root();
        hold_wasm_inputs(&mut node, [AckSet::empty(), acks]).await;
        for course in draining {
            assert!(node.operation.holds_waiting_record(course), "{course:?}");
        }
        for course in otherwise {
            assert!(!node.operation.holds_waiting_record(course), "{course:?}");
        }
    }

    /// A branch that keeps running keeps the inputs its guest holds undecided, here across a
    /// revision that keeps its guest: only the end of the branch answers them.
    #[nervix_primitives::test]
    async fn a_wasm_branch_that_keeps_its_guest_keeps_the_inputs_the_guest_holds() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let template = wasm_test_template(&runtime, &domain);
        let mut node = instantiate_wasm_test_node(&runtime, &domain, &template).await;
        let (first, mut first_outcome) = AckSet::root();
        let (second, mut second_outcome) = AckSet::root();
        hold_wasm_inputs(&mut node, [first, second]).await;

        node.apply_node_template(template)
            .assured("a revision that keeps the binding refreshes the branch in place");
        for outcome in [&mut first_outcome, &mut second_outcome] {
            assert!(
                timeout(Duration::from_millis(100), outcome.wait_for_progress())
                    .await
                    .is_err(),
                "a branch that keeps running keeps its guest's input undecided"
            );
        }

        drop(node);
        let ended = AckOutcome::NoAck(HELD_INPUT_ENDED.to_string());
        assert_eq!(first_outcome.wait().await, ended);
        assert_eq!(second_outcome.wait().await, ended);
    }

    /// Eviction ends a WASM branch with its guest, so it answers every input the guest still held
    /// as not processed, as every other end of the branch does.
    #[nervix_primitives::test]
    async fn an_evicted_wasm_branch_answers_the_inputs_its_guest_still_held() {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let template = wasm_test_template(&runtime, &domain);
        let processor = template.processor.clone();
        let input = template.input_relays[0].clone();
        let mut branch = BranchTemplate {
            revision: ProcessorPlanRevision::new(),
            owner: NodeUnitRef::new(
                NodeRef::new(
                    ModelKind::WasmProcessor,
                    RelayName::from(&processor.clone()),
                ),
                Unit::SINGLE,
            ),
            root_relay: input,
            parametrizer: None,
            branch_ttl: None,
            branch_max_branches: None,
            relays: HashMap::default(),
            processors: [(processor.clone(), template)].into_iter().collect(),
            wasm_state_reset: None,
            partition_transition: None,
        }
        .instantiate(
            &runtime,
            &domain,
            None,
            1,
            crate::runtime::BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .assured("the test publishes the WASM processor state identity before instantiation")
        .into_inner();
        let (first, first_outcome) = AckSet::root();
        let (second, second_outcome) = AckSet::root();
        hold_wasm_inputs(
            branch
                .processors
                .get_mut(&processor)
                .assured("the branch instantiates the template's one processor"),
            [first, second],
        )
        .await;

        branch.evict().await;
        drop(branch);

        let ended = AckOutcome::NoAck(HELD_INPUT_ENDED.to_string());
        assert_eq!(first_outcome.wait().await, ended);
        assert_eq!(second_outcome.wait().await, ended);
    }

    #[nervix_primitives::test]
    async fn wasm_template_refresh_keeps_the_guest_and_updates_its_routes() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let template = wasm_test_template(&runtime, &domain);
        let mut node = instantiate_wasm_test_node(&runtime, &domain, &template).await;

        let mut desired = template;
        assert!(matches!(
            &desired.operation,
            RelayProcessorOperationTemplate::WasmProcessor { .. }
        ));
        if let RelayProcessorOperationTemplate::WasmProcessor {
            output_routes,
            rejected_state_policy,
            ..
        } = &mut desired.operation
        {
            output_routes.routes[0].flush_policy = Some(RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(2),
                max_batch_size: 4096,
            });
            *rejected_state_policy = WasmRejectedStatePolicy::Reset;
        }

        node.apply_node_template(desired)
            .assured("an output-only WASM revision preserves the guest binding");
        assert!(matches!(
            &node.operation,
            RelayProcessorOperationNode::WasmProcessor { .. }
        ));
        if let RelayProcessorOperationNode::WasmProcessor {
            output_routes,
            rejected_state_policy,
            compiled,
            instance,
            ..
        } = &node.operation
        {
            assert_eq!(
                output_routes.routes[0].flush_policy,
                Some(RuntimeFlushPolicy::Each {
                    interval: Duration::from_secs(2),
                    max_batch_size: 4096,
                })
            );
            assert_eq!(*rejected_state_policy, WasmRejectedStatePolicy::Reset);
            assert!(compiled.is_none());
            assert!(instance.is_none());
        }
    }

    #[nervix_primitives::test]
    async fn processor_template_refresh_rejects_other_targets_topologies_and_kinds() {
        let runtime = Runtime::default();
        let domain = domain("default");
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::Deduplicator,
            named::<ModelName>("deduplicate_events"),
        );
        let input = named::<RelayName>("events");
        let template = RelayProcessorTemplate {
            kind: ModelKind::Deduplicator,
            processor: named("deduplicate_events"),
            input_relays: vec![input.clone()],
            input_collect_policies: [(
                input.clone(),
                RuntimeInputCollectPolicy {
                    interval: Duration::from_secs(1),
                    max_batch_size: Some(1024),
                },
            )]
            .into_iter()
            .collect(),
            from_where: HashMap::default(),
            compiled_from_where: HashMap::default(),
            filter_where: None,
            compiled_filter_where: HashMap::default(),
            materialized_state: Vec::new(),
            operation: RelayProcessorOperationTemplate::Deduplicator {
                output_routes: RelayProcessorOutputsTemplate {
                    routes: vec![RelayProcessorOutputTemplate {
                        output_relay: named("unique_events"),
                        construction: nervix_models::RouteConstruction::default(),
                        flush_policy: Some(RuntimeFlushPolicy::Immediate {
                            minimum: nervix_models::DataPlaneSettings::default()
                                .immediate_flush_minimum(),
                        }),
                        compiled_program: None,
                    }],
                },
                deduplicate_on: test_inherited_key_plan("event_id", ParseAsType::I64),
                max_time: Duration::from_secs(600),
                compiled_key_program: None,
            },
        };
        let revision = ProcessorPlanRevision::new();
        let mut node = template
            .instantiate(
                &runtime,
                &domain,
                ProcessorNodeBranch {
                    unit: Unit::SINGLE,
                    key: &None,
                    incarnation: 1,
                    own_wasm_generation: None,
                    work: None,
                },
                &revision,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .expect("deduplicator template must instantiate");
        let refusal = |node: &mut RelayProcessorNode, desired: RelayProcessorTemplate| {
            node.apply_node_template(desired)
                .expect_err("an incompatible template must not hot-refresh")
                .current_context()
                .to_string()
        };

        let mut other_target = template.clone();
        other_target.processor = named("other_events");
        assert_eq!(
            refusal(&mut node, other_target),
            "processor template targets deduplicator 'other_events', not deduplicator \
             'deduplicate_events'"
        );

        let mut other_input = template.clone();
        other_input.input_relays = vec![named("other_events")];
        assert_eq!(
            refusal(&mut node, other_input),
            "dynamic deduplicator update changed processor input topology"
        );

        let mut other_routes = template.clone();
        if let RelayProcessorOperationTemplate::Deduplicator { output_routes, .. } =
            &mut other_routes.operation
        {
            output_routes.routes.clear();
        }
        assert_eq!(
            refusal(&mut node, other_routes),
            "dynamic processor update changed its route topology"
        );

        let mut other_kind = template;
        other_kind.operation = RelayProcessorOperationTemplate::Junction {
            output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
        };
        assert_eq!(
            refusal(&mut node, other_kind),
            "dynamic processor update changed its operation kind"
        );
    }
}
