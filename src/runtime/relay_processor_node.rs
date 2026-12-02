//! Execution of one processor in a branch and execution unit.
//!
//! Layer: data plane.
//! - **Owns.** Applying a prepared processor program to branch-local input and output.
//! - **Depends on.** Bound processor plans, Arrow and retained branch services.
//! - **Must not know.** Plexus parsing, semantic Models or cluster scheduling policy.

use error_stack::{Report, ResultExt as _};
use nervix_models::DiscardedWorkKind;

use super::*;

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "one pending processor request applies backpressure to its relay"
    )
)]
const PROCESSOR_REQUEST_CAPACITY: usize = 1;

/// Every way a relay processor fails to take one input batch through its own operation before the
/// batch reaches its output routes. The processor names itself when it reports the failure, and
/// the acknowledgements of the input fail with it.
#[derive(Debug, thiserror::Error)]
pub(super) enum RelayProcessorError {
    #[error("failed to concatenate collected input from relay '{relay}'")]
    ConcatenateInput { relay: RelayName },
    #[error("could not inspect collected input from relay '{relay}'")]
    InspectCollectedInput { relay: RelayName },
    #[error("the {} program is not prepared", .filter.label())]
    MissingInputFilter { filter: ProcessorInputFilterKind },
    #[error("could not read the domain execution time")]
    ExecutionTime,
    #[error("the {} program is not prepared", .projection.clause())]
    MissingKeyProgram { projection: KeyProjectionKind },
    #[error("failed to build the {} input batch", .projection.clause())]
    KeyInput { projection: KeyProjectionKind },
    #[error("failed to evaluate the {} expressions", .projection.clause())]
    EvaluateKey { projection: KeyProjectionKind },
    #[error("failed to build the deduplicated output batch")]
    DeduplicatedBatch,
    #[error("failed to decode the input batch into messages")]
    DecodeInput,
    #[error("{buffers} output buffers do not match {routes} output routes")]
    OutputBufferCount { buffers: usize, routes: usize },
}

struct ProcessorInputExpressionContext<'a> {
    materialized_state: &'a HashMap<String, RuntimeValue>,
    execution_now: Timestamp,
}

impl RelayProcessorNode {
    pub(super) async fn resolve_materialized_dependencies(
        &self,
        branch: &mut BranchRuntime,
        branch_key: &Option<BranchKey>,
        execution_now: Timestamp,
    ) -> error_stack::Result<MaterializedDependencyResolution, ProcessorMaterializedError> {
        let routing = branch.domain_routing().change_context_lazy(|| {
            ProcessorMaterializedError::DomainRouting {
                branch: BranchScope::from(branch_key),
            }
        })?;
        branch
            .runtime
            .inner
            .fault_injection
            .delay_materialized_dependency_read_if_armed(&branch.domain, self.kind, &self.processor)
            .await;
        branch
            .runtime
            .resolve_materialized_dependencies(
                routing,
                &branch.domain,
                branch_key,
                &self.materialized_state,
                execution_now,
            )
            .await
            .change_context_lazy(|| ProcessorMaterializedError::Resolve {
                branch: BranchScope::from(branch_key),
            })
    }

    pub(super) fn refresh(&mut self, routing: &DomainRoutingSnapshot) {
        let node = NodeUnitRef::new(NodeRef::new(self.kind, self.processor.clone()), self.unit);
        let Some(plan) = routing.processor_plans.get(&node) else {
            warn!(
                kind = self.kind.as_str(),
                processor = self.processor.as_str(),
                "published processor plan is absent"
            );
            return;
        };
        if self.applied_revision.is_same_as(&plan.template.revision) {
            return;
        }
        let Some(template) = plan.template.processors.get(&self.processor).cloned() else {
            warn!(
                kind = self.kind.as_str(),
                processor = self.processor.as_str(),
                "published processor plan does not contain its named processor"
            );
            return;
        };
        if let Err(error) = self.apply_node_template(template) {
            warn!(
                kind = self.kind.as_str(),
                processor = self.processor.as_str(),
                error = %format_args!("{error:#}"),
                "failed to apply published processor plan"
            );
            return;
        }
        self.applied_revision = plan.template.revision.clone();
    }

    pub(super) fn apply_node_template(
        &mut self,
        template: RelayProcessorTemplate,
    ) -> error_stack::Result<(), ProcessorTemplateError> {
        if self.kind != template.kind || self.processor != template.processor {
            return Err(Report::new(ProcessorTemplateError::TargetMismatch {
                template_kind: template.kind,
                template_processor: template.processor.clone(),
                kind: self.kind,
                processor: self.processor.clone(),
            }));
        }
        if self.input_relays != template.input_relays {
            return Err(Report::new(ProcessorTemplateError::InputTopology {
                kind: self.kind,
            }));
        }
        if self.materialized_state != template.materialized_state {
            return Err(Report::new(
                ProcessorTemplateError::MaterializedDependencies { kind: self.kind },
            ));
        }
        self.operation.apply_template(&template.operation)?;

        let mut previous_collectors = std::mem::take(&mut self.input_collectors);
        self.input_collectors = template
            .input_collect_policies
            .into_iter()
            .map(|(relay, policy)| {
                let mut collector = previous_collectors
                    .remove(&relay)
                    .unwrap_or_else(|| RuntimeInputCollector::new(policy));
                collector.reconfigure(policy);
                (relay, collector)
            })
            .collect();

        self.from_where = template.from_where;
        self.compiled_from_where = template.compiled_from_where;
        self.filter_where = template.filter_where;
        self.compiled_filter_where = template.compiled_filter_where;
        self.general_error_policy = template.general_error_policy;
        Ok(())
    }

    pub(super) async fn filter_input_batch(
        &mut self,
        branch: &mut BranchRuntime,
        incoming_relay: &RelayName,
        batch: RelayRecordBatch,
        materialized_state: &HashMap<String, RuntimeValue>,
        execution_now: Timestamp,
    ) -> Option<RelayRecordBatch> {
        let batch = self
            .filter_input_batch_with_kind(
                branch,
                incoming_relay,
                batch,
                ProcessorInputFilterKind::FromWhere,
                ProcessorInputExpressionContext {
                    materialized_state,
                    execution_now,
                },
            )
            .await?;
        self.filter_input_batch_with_kind(
            branch,
            incoming_relay,
            batch,
            ProcessorInputFilterKind::FilterWhere,
            ProcessorInputExpressionContext {
                materialized_state,
                execution_now,
            },
        )
        .await
    }

    pub(super) fn concat_collected_input(
        &self,
        branch: &BranchRuntime,
        incoming_relay: &RelayName,
        batches: Vec<RelayRecordBatch>,
    ) -> Option<RelayRecordBatch> {
        let acks = batches
            .iter()
            .flat_map(|batch| batch.acks.iter().cloned())
            .collect::<Vec<_>>();
        match RelayRecordBatch::concat(batches) {
            Ok(batch) => Some(batch),
            Err(error) => {
                branch.runtime.handle_internal_processor_error_for_acks(
                    &branch.domain,
                    self.kind,
                    &self.processor,
                    &self.general_error_policy,
                    acks.iter(),
                    &error.change_context(RelayProcessorError::ConcatenateInput {
                        relay: incoming_relay.clone(),
                    }),
                );
                None
            }
        }
    }

    pub(super) fn accept_input<'a>(
        &'a mut self,
        branch: &'a mut BranchRuntime,
        incoming_relay: &'a RelayName,
        batch: RelayRecordBatch,
        snapshot: &'a DomainExecutionSnapshot,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let domain_clock = branch.domain_clock.clone();
            let Some(collector) = self.input_collectors.get_mut(incoming_relay) else {
                self.execute(branch, incoming_relay, batch).await;
                return;
            };
            if !collector.push(batch, &domain_clock, snapshot) {
                return;
            }
            let batches = collector.take_pending();
            let Some(batch) = self.concat_collected_input(branch, incoming_relay, batches) else {
                return;
            };
            self.execute(branch, incoming_relay, batch).await;
        })
    }

    pub(super) fn flush_due_collected_inputs<'a>(
        &'a mut self,
        branch: &'a mut BranchRuntime,
        snapshot: &'a DomainExecutionSnapshot,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let domain_clock = branch.domain_clock.clone();
            let mut due_relays = Vec::new();
            for (relay, collector) in &self.input_collectors {
                match collector.is_due(&domain_clock, snapshot) {
                    Ok(true) => due_relays.push(relay.clone()),
                    Ok(false) => {}
                    Err(error) => {
                        let acks = collector.merged_acks();
                        branch.runtime.handle_internal_processor_error_for_acks(
                            &branch.domain,
                            self.kind,
                            &self.processor,
                            &self.general_error_policy,
                            [&acks],
                            &error.change_context(RelayProcessorError::InspectCollectedInput {
                                relay: relay.clone(),
                            }),
                        );
                    }
                }
            }
            for relay in due_relays {
                let batches = match self.input_collectors.get_mut(&relay) {
                    Some(collector) => collector.take_pending(),
                    None => Vec::new(),
                };
                let Some(batch) = self.concat_collected_input(branch, &relay, batches) else {
                    continue;
                };
                self.execute(branch, &relay, batch).await;
            }
        })
    }

    pub(super) fn flush_all_collected_inputs<'a>(
        &'a mut self,
        branch: &'a mut BranchRuntime,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let pending_relays = self
                .input_collectors
                .iter()
                .filter_map(|(relay, collector)| (!collector.is_empty()).then_some(relay.clone()))
                .collect::<Vec<_>>();
            for relay in pending_relays {
                let batches = match self.input_collectors.get_mut(&relay) {
                    Some(collector) => collector.take_pending(),
                    None => Vec::new(),
                };
                let Some(batch) = self.concat_collected_input(branch, &relay, batches) else {
                    continue;
                };
                self.execute(branch, &relay, batch).await;
            }
        })
    }

    pub(super) fn drop_collected_inputs(&mut self, reason: &str) {
        for collector in self.input_collectors.values_mut() {
            for batch in collector.take_pending() {
                for ack in batch.acks {
                    ack.no_ack(reason.to_string());
                }
            }
        }
    }

    /// Releases as done every message this branch's processor holds, as the drop that destroys
    /// the processor does, and counts what it released by kind: collected input and output
    /// waiting in a route's buffer, `REQUIRED WAIT` messages, rows resting in a window, rows a
    /// reorderer holds, records a correlator holds and messages a WASM guest holds.
    pub(super) fn release_held_work_as_done(
        &mut self,
        released: &mut entity_drop::DiscardedWorkCounts,
    ) {
        for collector in self.input_collectors.values_mut() {
            for batch in collector.take_pending() {
                released.release_batch(DiscardedWorkKind::UnprocessedMessages, batch);
            }
        }
        for pending in std::mem::take(&mut self.pending_materialized) {
            let ParkedMaterializedBatch {
                batch,
                required_wait,
                ..
            } = pending.into_parked();
            // A parked share becomes active again before it is acknowledged.
            drop(required_wait);
            released.release_batch(DiscardedWorkKind::WaitingMessages, batch);
        }
        for route in &mut self.operation.output_routes_mut().routes {
            route.clear_flush_timer();
            for batch in std::mem::take(&mut route.pending) {
                released.release_batch(DiscardedWorkKind::UnprocessedMessages, batch);
            }
        }
        match &mut self.operation {
            RelayProcessorOperationNode::WindowProcessor { state, .. } => {
                let rows = state.release_retained_as_done();
                released.add(DiscardedWorkKind::WindowRows, rows);
            }
            RelayProcessorOperationNode::Reorderer { output_buffers, .. } => {
                for buffer in output_buffers.iter_mut() {
                    for acks in buffer.acks() {
                        acks.ack_success();
                    }
                    released.add(DiscardedWorkKind::HeldRows, buffer.held_rows());
                    buffer.clear();
                }
            }
            RelayProcessorOperationNode::Correlator { state, .. } => {
                for pending in std::mem::take(&mut state.pending_left) {
                    pending.message.acks.ack_success();
                    released.add(DiscardedWorkKind::WaitingRecords, 1);
                }
                for pending in std::mem::take(&mut state.pending_right) {
                    pending.message.acks.ack_success();
                    released.add(DiscardedWorkKind::WaitingRecords, 1);
                }
            }
            RelayProcessorOperationNode::WasmProcessor {
                ack_map, pending, ..
            } => {
                for (_, held) in ack_map.drain() {
                    held.acks.ack_success();
                    released.add(DiscardedWorkKind::UnprocessedMessages, 1);
                }
                for batch in std::mem::take(pending) {
                    released.release_batch(DiscardedWorkKind::UnprocessedMessages, batch);
                }
            }
            RelayProcessorOperationNode::Deduplicator { .. }
            | RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Inferencer { .. } => {}
        }
    }

    /// Begin a new window lifetime without rows or panes from an earlier appearance of its key.
    /// Eviction also uses this before publishing the final empty checkpoint.
    pub(super) fn reset_window_state(&mut self) {
        if let RelayProcessorOperationNode::WindowProcessor {
            plan,
            state,
            replicated_state,
            ..
        } = &mut self.operation
        {
            *state = WindowProcessorState::new(plan, state.incarnation);
            replicated_state.generations.mark_live_dirty();
        }
    }

    pub(super) fn evict_inferencer_state(&mut self) {
        if let RelayProcessorOperationNode::Inferencer { session, .. } = &self.operation
            && let Some(carried) = session.carried()
        {
            carried.evict();
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "retirement follows the exact branch task and its final checkpoint ending"
        )
    )]
    pub(super) fn retire_evicted_inferencer_state(&self, runtime: &Runtime) {
        if let RelayProcessorOperationNode::Inferencer { session, .. } = &self.operation
            && let Some(carried) = session.carried()
        {
            runtime
                .inner
                .state_replication_routing
                .retire_inferencer(carried.publication());
        }
    }

    async fn filter_input_batch_with_kind(
        &mut self,
        branch: &mut BranchRuntime,
        incoming_relay: &RelayName,
        batch: RelayRecordBatch,
        kind: ProcessorInputFilterKind,
        context: ProcessorInputExpressionContext<'_>,
    ) -> Option<RelayRecordBatch> {
        let ProcessorInputExpressionContext {
            materialized_state,
            execution_now,
        } = context;
        let Some(_filter_where) = (match kind {
            ProcessorInputFilterKind::FromWhere => self.from_where.get(incoming_relay),
            ProcessorInputFilterKind::FilterWhere => self.filter_where.as_ref(),
        }) else {
            return Some(batch);
        };
        let program = match kind {
            ProcessorInputFilterKind::FromWhere => self.compiled_from_where.get(incoming_relay),
            ProcessorInputFilterKind::FilterWhere => self.compiled_filter_where.get(incoming_relay),
        }
        .cloned();
        let Some(program) = program else {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                self.kind,
                &self.processor,
                &self.general_error_policy,
                batch.acks.iter(),
                &Report::new(RelayProcessorError::MissingInputFilter { filter: kind }),
            );
            return None;
        };
        let plan = match plan_filter_map_messages(
            ProgramRun {
                executor: branch.runtime.executor(),
                now: execution_now,
                ack_timing: &self.remote_ack_timing,
            },
            self.kind.as_str(),
            &self.processor,
            kind.error_operation(),
            &program,
            batch,
            materialized_state,
        )
        .await
        {
            Ok(plan) => plan,
            Err(failure) => {
                branch.runtime.handle_internal_processor_error_for_acks(
                    &branch.domain,
                    self.kind,
                    &self.processor,
                    &self.general_error_policy,
                    failure.acks.iter(),
                    &failure.error,
                );
                return None;
            }
        };
        branch
            .runtime
            .handle_planned_message_errors(
                branch.routing_snapshot.as_deref(),
                &branch.domain,
                NodeRef::new(self.kind, self.processor.clone()),
                None,
                plan.message_errors,
            )
            .await;
        plan.batch
    }

    pub(super) fn execute<'a>(
        &'a mut self,
        branch: &'a mut BranchRuntime,
        incoming_relay: &'a RelayName,
        batch: RelayRecordBatch,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        self.execute_input(branch, incoming_relay, batch, None)
    }

    /// Re-evaluates every message parked on `REQUIRED WAIT` against the state present now.
    ///
    /// A message keeps its park while its dependencies are read, and one whose dependency is still
    /// absent returns to the queue with that same park. Unparking it for the read would report its
    /// acknowledgement as active work for as long as the read takes, on this node and, through its
    /// root's progress, at the node that admitted it, and a drain that observed that work would
    /// request another flush generation, which re-evaluates the message once more.
    pub(super) async fn retry_parked(&mut self, branch: &mut BranchRuntime) {
        let parked = self.pending_materialized.len();
        for _ in 0..parked {
            nervix_primitives::task::consume_budget().await;
            let Some(pending) = self.pending_materialized.pop_front() else {
                break;
            };
            let ParkedMaterializedBatch {
                input_relay,
                batch,
                required_wait,
            } = pending.into_parked();
            self.execute_input(branch, &input_relay, batch, Some(required_wait))
                .await;
        }
    }

    /// Takes `batch` through this processor's operation. A message re-evaluated from `REQUIRED
    /// WAIT` brings `required_wait`, the park it still holds: it keeps that park when it has to
    /// wait again, and leaves it before anything acknowledges, fails or forwards it. Fresh input
    /// brings none.
    fn execute_input<'a>(
        &'a mut self,
        branch: &'a mut BranchRuntime,
        incoming_relay: &'a RelayName,
        batch: RelayRecordBatch,
        required_wait: Option<AckParkGuard>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let routing = match branch.domain_routing() {
                Ok(routing) => routing,
                Err(error) => {
                    drop(required_wait);
                    branch.runtime.handle_internal_processor_error_for_acks(
                        &branch.domain,
                        self.kind,
                        &self.processor,
                        &self.general_error_policy,
                        batch.acks.iter(),
                        &error,
                    );
                    return;
                }
            };
            self.refresh(routing);
            let execution_snapshot = match branch.domain_clock.snapshot() {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    drop(required_wait);
                    branch.runtime.handle_internal_processor_error_for_acks(
                        &branch.domain,
                        self.kind,
                        &self.processor,
                        &self.general_error_policy,
                        batch.acks.iter(),
                        &error.change_context(RelayProcessorError::ExecutionTime),
                    );
                    return;
                }
            };
            let execution_now = execution_snapshot.now();
            let materialized_values = match self
                .resolve_materialized_dependencies(branch, &batch.key, execution_now)
                .await
            {
                Ok(MaterializedDependencyResolution::Ready(values)) => {
                    drop(required_wait);
                    values
                }
                Ok(MaterializedDependencyResolution::Skip) => {
                    drop(required_wait);
                    for ack in batch.acks.iter() {
                        ack.ack_success();
                    }
                    return;
                }
                Ok(MaterializedDependencyResolution::Wait) => {
                    let parks_first = required_wait.is_none();
                    let pending = match required_wait {
                        Some(required_wait) => PendingMaterializedBatch::parked_again(
                            incoming_relay.clone(),
                            batch,
                            required_wait,
                        ),
                        None => PendingMaterializedBatch::new(incoming_relay.clone(), batch),
                    };
                    self.pending_materialized.push_back(pending);
                    if parks_first {
                        branch
                            .runtime
                            .inner
                            .fault_injection
                            .record_materialized_wait_if_armed(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                            );
                    }
                    return;
                }
                Err(error) => {
                    drop(required_wait);
                    branch.runtime.handle_internal_processor_error_for_acks(
                        &branch.domain,
                        self.kind,
                        &self.processor,
                        &self.general_error_policy,
                        batch.acks.iter(),
                        &error,
                    );
                    return;
                }
            };
            let Some(batch) = self
                .filter_input_batch(
                    branch,
                    incoming_relay,
                    batch,
                    &materialized_values,
                    execution_now,
                )
                .await
            else {
                return;
            };
            match &mut self.operation {
                RelayProcessorOperationNode::Deduplicator {
                    output_routes,
                    deduplicate_on: _,
                    max_time,
                    compiled_key_program,
                    keyspace,
                } => {
                    let key_input_batch = batch.batch.clone();
                    let key_input_keys = batch.keys.clone();
                    let Some(key_program) = compiled_key_program.as_ref() else {
                        branch.runtime.handle_internal_processor_error_for_acks(
                            &branch.domain,
                            self.kind,
                            &self.processor,
                            &self.general_error_policy,
                            batch.acks.iter(),
                            &Report::new(RelayProcessorError::MissingKeyProgram {
                                projection: KeyProjectionKind::Deduplicator,
                            }),
                        );
                        return;
                    };
                    let lookup_columns = HashMap::default();
                    let vm_batch = match project_vm_input_batch(
                        &key_program.program.input_schema,
                        &VmInputProjectionSources {
                            carrier: &key_input_batch,
                            namespace_batches: &[],
                            strict_namespaces: &[],
                            keys: &key_input_keys,
                            side_inputs: &materialized_values,
                            ingest_metadata: None,
                            lookup_columns: &lookup_columns,
                            uninitialized: None,
                        },
                        None,
                    ) {
                        Ok(batch) => batch,
                        Err(error) => {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                &self.general_error_policy,
                                batch.acks.iter(),
                                &error.change_context(RelayProcessorError::KeyInput {
                                    projection: KeyProjectionKind::Deduplicator,
                                }),
                            );
                            return;
                        }
                    };
                    let key_result = self
                        .remote_ack_timing
                        .keep_alive_while_pending(
                            &batch,
                            execute_program_with_selection_in_context(
                                branch.runtime.executor(),
                                &key_program.program,
                                &vm_batch,
                                &VmExecutionContext {
                                    now: execution_now,
                                    injector: None,
                                },
                            ),
                        )
                        .await;
                    let key_result = match key_result {
                        Ok(result) => result,
                        Err(error) => {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                &self.general_error_policy,
                                batch.acks.iter(),
                                &error.change_context(RelayProcessorError::EvaluateKey {
                                    projection: KeyProjectionKind::Deduplicator,
                                }),
                            );
                            return;
                        }
                    };

                    let mut dedup_keys = Vec::new();
                    let mut forwarded_rows = Vec::new();
                    for (row, acks) in batch.acks.iter().enumerate() {
                        trace!(
                            processor = self.processor.as_str(),
                            operator = "deduplicator",
                            "parametrized relay operator received message"
                        );

                        let dedup_key = DeduplicatorKey::new(
                            (0..key_program.key_count)
                                .map(|index| {
                                    reorder_key_part(
                                        key_result
                                            .batch
                                            .column(key_program.key_column_offset + index),
                                        row,
                                    )
                                })
                                .collect(),
                        );
                        if keyspace.reserve_new_key(dedup_key.clone(), execution_now, *max_time) {
                            dedup_keys.push(dedup_key);
                            forwarded_rows.push(row);
                        } else {
                            debug!(
                                deduplicator = self.processor.as_str(),
                                "parametrized deduplicator dropped duplicate message"
                            );
                            acks.ack_success();
                        }
                    }

                    if forwarded_rows.is_empty() {
                        return;
                    }

                    let forwarded = match batch.take(&forwarded_rows) {
                        Ok(batch) => batch,
                        Err(failure) => {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                &self.general_error_policy,
                                failure.preserved.iter(),
                                &failure
                                    .error
                                    .change_context(RelayProcessorError::DeduplicatedBatch),
                            );
                            return;
                        }
                    };

                    let Some(dispatched_acks) = dispatch_processor_outputs(
                        ProcessorOutputDispatchContext {
                            branch,
                            node_kind: self.kind,
                            entity_kind: self.kind,
                            processor: &self.processor,
                            general_error_policy: &self.general_error_policy,
                            materialized_state: ProcessorMaterializedState::Admitted(
                                &materialized_values,
                            ),
                            execution_now,
                        },
                        output_routes,
                        forwarded,
                    )
                    .await
                    else {
                        keyspace.remove_reserved_keys(&dedup_keys);
                        return;
                    };

                    for ack in dispatched_acks {
                        ack.ack_success();
                    }
                }
                RelayProcessorOperationNode::WindowProcessor {
                    output_routes,
                    width_messages,
                    step_messages,
                    width_duration,
                    step_duration,
                    plan,
                    compiled_aggregates,
                    state,
                    replicated_state,
                    ..
                } => {
                    let messages = match batch.try_into_messages() {
                        Ok(messages) => messages,
                        Err(error_and_batch) => {
                            let failure = *error_and_batch;
                            let batch = failure.preserved;
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                &self.general_error_policy,
                                batch.acks.iter(),
                                &failure
                                    .error
                                    .change_context(RelayProcessorError::DecodeInput),
                            );
                            return;
                        }
                    };
                    let Some(first_message) = messages.first() else {
                        return;
                    };
                    // Every route's aggregate arguments are evaluated over the whole batch once.
                    let evaluated = self
                        .remote_ack_timing
                        .keep_alive_while_pending(
                            messages.as_slice(),
                            evaluate_window_arguments(
                                branch.runtime.executor(),
                                plan,
                                compiled_aggregates,
                                first_message.record.batch(),
                                execution_now,
                            ),
                        )
                        .await;
                    let mut evaluated = match evaluated {
                        Ok(evaluated) => evaluated,
                        Err(failure) => {
                            // A failure of the whole batch fails every one of its messages.
                            for message in messages {
                                nervix_primitives::task::consume_budget().await;
                                branch
                                    .runtime
                                    .handle_message_error(
                                        MessageErrorSourceContext {
                                            routing: branch.routing_snapshot.as_deref(),
                                            domain: &branch.domain,
                                            node_kind: self.kind,
                                            node: &self.processor,
                                            execution_now,
                                        },
                                        message,
                                        MessageErrorFailure::new(
                                            None,
                                            MessageErrorClass::EVALUATION,
                                            format!(
                                                "window processor '{}' aggregate input failed: \
                                                 {failure:#}",
                                                self.processor.as_str(),
                                            ),
                                            MessageErrorOperation::Window,
                                        ),
                                    )
                                    .await;
                            }
                            return;
                        }
                    };
                    let mut pending = VecDeque::with_capacity(messages.len());
                    for (row, message) in messages.into_iter().enumerate() {
                        nervix_primitives::task::consume_budget().await;
                        let Some(refusal) = evaluated.take_refusal(row) else {
                            pending.push_back(WindowAdmission { message, row });
                            continue;
                        };
                        branch
                            .runtime
                            .handle_message_error(
                                MessageErrorSourceContext {
                                    routing: branch.routing_snapshot.as_deref(),
                                    domain: &branch.domain,
                                    node_kind: self.kind,
                                    node: &self.processor,
                                    execution_now,
                                },
                                message,
                                MessageErrorFailure::new(
                                    None,
                                    MessageErrorClass::EVALUATION,
                                    format!(
                                        "window processor '{}' aggregate input failed: {refusal:#}",
                                        self.processor.as_str(),
                                    ),
                                    MessageErrorOperation::Window,
                                ),
                            )
                            .await;
                    }
                    // Rows are admitted in runs that end where the window fills, so every
                    // emission covers exactly the rows admitted before it.
                    let mut budget_limited = false;
                    while !pending.is_empty() {
                        nervix_primitives::task::consume_budget().await;
                        let run_len = if budget_limited {
                            1
                        } else {
                            state.admission_run_len(&pending, *width_messages, *width_duration)
                        };
                        let run = pending.drain(..run_len).collect::<Vec<_>>();
                        if let Err(error) =
                            state.check_admission(plan, Some(&evaluated.columns), &run)
                        {
                            if run.len() > 1 {
                                // Retry one row at a time so a large batch cannot cause rows
                                // that individually fit to be refused with the oversized run.
                                for admission in run.into_iter().rev() {
                                    pending.push_front(admission);
                                }
                                budget_limited = true;
                                continue;
                            }
                            for admission in run {
                                nervix_primitives::task::consume_budget().await;
                                branch
                                    .runtime
                                    .handle_message_error(
                                        MessageErrorSourceContext {
                                            routing: branch.routing_snapshot.as_deref(),
                                            domain: &branch.domain,
                                            node_kind: self.kind,
                                            node: &self.processor,
                                            execution_now,
                                        },
                                        admission.message,
                                        // The row is fine, but the window's retention bound
                                        // cannot hold it.
                                        MessageErrorFailure::new(
                                            None,
                                            MessageErrorClass::LIMIT,
                                            format!(
                                                "window processor '{}' cannot admit row: {error:#}",
                                                self.processor.as_str(),
                                            ),
                                            MessageErrorOperation::Window,
                                        ),
                                    )
                                    .await;
                            }
                            continue;
                        }
                        let last_timestamp = run
                            .last()
                            .map(|admission| message_timestamp(&admission.message));
                        state.admit(&evaluated.columns, run);
                        replicated_state.generations.mark_live_dirty();
                        let Some(now) = last_timestamp else {
                            continue;
                        };
                        let changed = flush_ready_window_processor(
                            WindowFlushContext {
                                node_kind: self.kind,
                                processor: &self.processor,
                                general_error_policy: &self.general_error_policy,
                                branch,
                                output_routes,
                                materialized_state: &self.materialized_state,
                                execution_now,
                            },
                            state,
                            plan,
                            compiled_aggregates,
                            WindowBounds {
                                width_messages: *width_messages,
                                step_messages: *step_messages,
                                width_duration: *width_duration,
                                step_duration: *step_duration,
                            },
                            now,
                        )
                        .await;
                        if changed {
                            replicated_state.generations.mark_live_dirty();
                        }
                    }
                }
                RelayProcessorOperationNode::Reorderer {
                    output_routes,
                    order_by: _,
                    max_time: _,
                    compiled_program,
                    output_buffers,
                    arrival_sequence,
                } => {
                    let Some(program) = compiled_program.as_ref() else {
                        branch.runtime.handle_internal_processor_error_for_acks(
                            &branch.domain,
                            self.kind,
                            &self.processor,
                            &self.general_error_policy,
                            batch.acks.iter(),
                            &Report::new(RelayProcessorError::MissingKeyProgram {
                                projection: KeyProjectionKind::Reorderer,
                            }),
                        );
                        return;
                    };
                    let lookup_columns = HashMap::default();
                    let vm_batch = match project_vm_input_batch(
                        &program.program.input_schema,
                        &VmInputProjectionSources {
                            carrier: &batch.batch,
                            namespace_batches: &[],
                            strict_namespaces: &[],
                            keys: &batch.keys,
                            side_inputs: &materialized_values,
                            ingest_metadata: None,
                            lookup_columns: &lookup_columns,
                            uninitialized: None,
                        },
                        None,
                    ) {
                        Ok(batch) => batch,
                        Err(error) => {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                &self.general_error_policy,
                                batch.acks.iter(),
                                &error.change_context(RelayProcessorError::KeyInput {
                                    projection: KeyProjectionKind::Reorderer,
                                }),
                            );
                            return;
                        }
                    };
                    let key_result = self
                        .remote_ack_timing
                        .keep_alive_while_pending(
                            &batch,
                            self.remote_ack_timing.keep_alive_while_pending(
                                output_buffers.as_slice(),
                                execute_program_with_selection_in_context(
                                    branch.runtime.executor(),
                                    &program.program,
                                    &vm_batch,
                                    &VmExecutionContext {
                                        now: execution_now,
                                        injector: None,
                                    },
                                ),
                            ),
                        )
                        .await;
                    let key_result = match key_result {
                        Ok(result) => result,
                        Err(error) => {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                &self.general_error_policy,
                                batch.acks.iter(),
                                &error.change_context(RelayProcessorError::EvaluateKey {
                                    projection: KeyProjectionKind::Reorderer,
                                }),
                            );
                            return;
                        }
                    };
                    if output_buffers.len() != output_routes.routes.len() {
                        branch.runtime.handle_internal_processor_error_for_acks(
                            &branch.domain,
                            self.kind,
                            &self.processor,
                            &self.general_error_policy,
                            batch.acks.iter(),
                            &Report::new(RelayProcessorError::OutputBufferCount {
                                buffers: output_buffers.len(),
                                routes: output_routes.routes.len(),
                            }),
                        );
                        return;
                    }
                    let row_count = batch.batch.batch().num_rows();
                    let mut row_ordering = Vec::with_capacity(row_count);
                    for row in 0..row_count {
                        let key = (0..program.key_count)
                            .map(|index| {
                                reorder_key_part(
                                    key_result.batch.column(program.key_column_offset + index),
                                    row,
                                )
                            })
                            .collect::<Vec<_>>();
                        let sequence = *arrival_sequence;
                        *arrival_sequence = arrival_sequence
                            .checked_add(1)
                            .assured("a reorderer cannot admit 2^64 rows in one branch");
                        row_ordering.push(ReordererRowOrder {
                            key,
                            arrival_sequence: sequence,
                        });
                    }
                    let row_ordering = Arc::new(row_ordering);
                    let domain_clock = branch.domain_clock.clone();
                    let flush_snapshot = match domain_clock.snapshot() {
                        Ok(snapshot) => snapshot,
                        Err(error) => {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                &self.general_error_policy,
                                batch.acks.iter(),
                                &error.change_context(RouteOutputError::BufferClock),
                            );
                            return;
                        }
                    };
                    let route_batches = batch.into_attached_fanout(output_routes.routes.len());
                    let mut due_outputs = Vec::new();
                    for (output_index, route_batch) in route_batches.into_iter().enumerate() {
                        let output_buffer = &mut output_buffers[output_index];
                        output_buffer.push(route_batch, Arc::clone(&row_ordering), execution_now);
                        let output = &mut output_routes.routes[output_index];
                        match output.schedule_input_flush(
                            &domain_clock,
                            &flush_snapshot,
                            output_buffer.estimated_bytes(),
                        ) {
                            Ok(Some(true)) => due_outputs.push(output_index),
                            Ok(Some(false)) => {}
                            Ok(None) => {
                                branch.runtime.handle_internal_processor_error_for_acks(
                                    &branch.domain,
                                    self.kind,
                                    &self.processor,
                                    &self.general_error_policy,
                                    output_buffer.acks(),
                                    &Report::new(RouteOutputError::MissingFlushPolicy {
                                        relay: output.relay.clone(),
                                    }),
                                );
                                output_buffer.clear();
                            }
                            Err(error) => {
                                branch.runtime.handle_internal_processor_error_for_acks(
                                    &branch.domain,
                                    self.kind,
                                    &self.processor,
                                    &self.general_error_policy,
                                    output_buffer.acks(),
                                    &error.change_context(RouteOutputError::StartFlushDeadline {
                                        relay: output.relay.clone(),
                                    }),
                                );
                                output_buffer.clear();
                                output.clear_flush_timer();
                            }
                        }
                    }
                    for output_index in due_outputs {
                        flush_branch_reorderer_output(
                            ReordererFlushContext {
                                branch,
                                node_kind: self.kind,
                                processor: &self.processor,
                                general_error_policy: &self.general_error_policy,
                                output_routes,
                                materialized_state: &self.materialized_state,
                                execution_now,
                            },
                            &mut output_buffers[output_index],
                            output_index,
                        )
                        .await;
                    }
                }
                RelayProcessorOperationNode::Correlator {
                    output_routes,
                    left_relays,
                    right_relays,
                    correlate_where: _,
                    match_policy,
                    max_time: _,
                    timeout_policy: _,
                    compiled_where_program,
                    compiled_output_programs,
                    state,
                } => {
                    let side = if left_relays.contains(incoming_relay) {
                        CorrelatorSide::Left
                    } else if right_relays.contains(incoming_relay) {
                        CorrelatorSide::Right
                    } else {
                        branch.runtime.handle_internal_processor_error_for_acks(
                            &branch.domain,
                            self.kind,
                            &self.processor,
                            &self.general_error_policy,
                            batch.acks.iter(),
                            &Report::new(CorrelatorError::UnexpectedRelay {
                                relay: incoming_relay.clone(),
                            }),
                        );
                        return;
                    };
                    let Some(where_program) = compiled_where_program.as_ref() else {
                        branch.runtime.handle_internal_processor_error_for_acks(
                            &branch.domain,
                            self.kind,
                            &self.processor,
                            &self.general_error_policy,
                            batch.acks.iter(),
                            &Report::new(CorrelatorError::MissingMatchProgram),
                        );
                        return;
                    };
                    let messages = match batch.clone().try_into_messages() {
                        Ok(messages) => messages,
                        Err(error_and_batch) => {
                            let failure = *error_and_batch;
                            let batch = failure.preserved;
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                &self.general_error_policy,
                                batch.acks.iter(),
                                &failure
                                    .error
                                    .change_context(RelayProcessorError::DecodeInput),
                            );
                            return;
                        }
                    };

                    let mut correlations =
                        Vec::<(CorrelatorPendingMessage, CorrelatorPendingMessage)>::new();
                    let materialized_state = Arc::new(materialized_values);
                    for message in messages {
                        nervix_primitives::task::consume_budget().await;
                        let incoming = CorrelatorPendingMessage {
                            received_at: execution_now,
                            message,
                            materialized_state: materialized_state.clone(),
                        };
                        match self
                            .remote_ack_timing
                            .keep_alive_while_pending(
                                &batch,
                                self.remote_ack_timing.keep_alive_while_pending(
                                    correlations.as_slice(),
                                    correlate_incoming_message(
                                        ProgramRun {
                                            executor: branch.runtime.executor(),
                                            now: execution_now,
                                            ack_timing: &self.remote_ack_timing,
                                        },
                                        where_program,
                                        side,
                                        *match_policy,
                                        state,
                                        incoming,
                                    ),
                                ),
                            )
                            .await
                        {
                            Ok(Some(pair)) => correlations.push(pair),
                            Ok(None) => {}
                            Err(failure) => {
                                branch.runtime.handle_internal_processor_error_for_acks(
                                    &branch.domain,
                                    self.kind,
                                    &self.processor,
                                    &self.general_error_policy,
                                    failure.acks.iter(),
                                    &failure.error,
                                );
                            }
                        }
                    }
                    if correlations.is_empty() {
                        return;
                    }

                    if output_routes.routes.is_empty()
                        || compiled_output_programs.len() != output_routes.routes.len()
                    {
                        branch.runtime.handle_internal_processor_error_for_acks(
                            &branch.domain,
                            self.kind,
                            &self.processor,
                            &self.general_error_policy,
                            correlations.iter().flat_map(|(left, right)| {
                                [&left.message.acks, &right.message.acks]
                            }),
                            &Report::new(CorrelatorError::OutputProgramCount {
                                programs: compiled_output_programs.len(),
                                routes: output_routes.routes.len(),
                            }),
                        );
                        return;
                    }
                    let output_count = output_routes.routes.len();
                    let Some(output_programs) = compiled_output_programs
                        .iter()
                        .map(|program| program.as_deref())
                        .collect::<Option<Vec<_>>>()
                    else {
                        branch.runtime.handle_internal_processor_error_for_acks(
                            &branch.domain,
                            self.kind,
                            &self.processor,
                            &self.general_error_policy,
                            correlations.iter().flat_map(|(left, right)| {
                                [&left.message.acks, &right.message.acks]
                            }),
                            &Report::new(CorrelatorError::OutputProgramUnavailable),
                        );
                        return;
                    };
                    let matched = match CorrelatorMatchedBatch::from_correlations(
                        &correlations,
                        &output_programs,
                    ) {
                        Ok(matched) => matched,
                        Err(error) => {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                &self.general_error_policy,
                                correlations.iter().flat_map(|(left, right)| {
                                    [&left.message.acks, &right.message.acks]
                                }),
                                &error.change_context(CorrelatorError::MatchedBatch),
                            );
                            return;
                        }
                    };
                    let mut pair_acks = correlations
                        .iter()
                        .map(|(left, right)| {
                            AckSet::merged([
                                left.message.acks.attached(),
                                right.message.acks.attached(),
                            ])
                        })
                        .collect::<Vec<_>>();
                    for (output_index, output_program) in output_programs.into_iter().enumerate() {
                        nervix_primitives::task::consume_budget().await;
                        let route_acks = if output_index + 1 == output_count {
                            std::mem::take(&mut pair_acks)
                        } else {
                            pair_acks.iter().map(AckSet::attached).collect()
                        };
                        let outcomes = match self
                            .remote_ack_timing
                            .keep_alive_while_pending(
                                &*state,
                                evaluate_correlator_output_batch(
                                    ProgramRun {
                                        executor: branch.runtime.executor(),
                                        now: execution_now,
                                        ack_timing: &self.remote_ack_timing,
                                    },
                                    &self.processor,
                                    output_program,
                                    &matched,
                                    route_acks,
                                ),
                            )
                            .await
                        {
                            Ok(outcomes) => outcomes,
                            Err(failure) => {
                                branch.runtime.handle_internal_processor_error_for_acks(
                                    &branch.domain,
                                    self.kind,
                                    &self.processor,
                                    &self.general_error_policy,
                                    failure.acks.iter(),
                                    &failure.error,
                                );
                                continue;
                            }
                        };
                        let mut messages = Vec::new();
                        for outcome in outcomes {
                            nervix_primitives::task::consume_budget().await;
                            match outcome {
                                Ok(Some(message)) => messages.push(message),
                                Ok(None) => {}
                                Err(error) => {
                                    branch
                                        .runtime
                                        .handle_structured_message_error(MessageErrorHandling {
                                            routing: branch.routing_snapshot.as_deref(),
                                            domain: &branch.domain,
                                            node_kind: self.kind,
                                            node: &self.processor,
                                            arms: Some(ErrorArmsSite::Route(output_index)),
                                            message: error.message,
                                            error: error.error,
                                            partial_output: error.partial_output,
                                            materialized_state: error.materialized_state,
                                            ingest_metadata: None,
                                            execution_now,
                                        })
                                        .await;
                                }
                            }
                        }
                        self.remote_ack_timing
                            .keep_alive_while_pending(
                                &*state,
                                enqueue_correlator_output(
                                    CorrelatorOutputContext {
                                        branch,
                                        node_kind: self.kind,
                                        processor: &self.processor,
                                        general_error_policy: &self.general_error_policy,
                                        output_routes,
                                    },
                                    output_index,
                                    messages,
                                    execution_now,
                                ),
                            )
                            .await;
                    }
                }
                RelayProcessorOperationNode::Junction { output_routes } => {
                    flush_branch_junction(
                        JunctionFlushContext {
                            branch,
                            node_kind: self.kind,
                            processor: &self.processor,
                            general_error_policy: &self.general_error_policy,
                            output_routes,
                            materialized_values: &materialized_values,
                            execution_now,
                        },
                        batch,
                    )
                    .await;
                }
                RelayProcessorOperationNode::Inferencer {
                    output_routes,
                    resource,
                    resource_version,
                    file,
                    compiled_input_program,
                    prepared,
                    session,
                } => {
                    inferencer_admission::InferencerAdmission {
                        branch,
                        processor: &self.processor,
                        general_error_policy: &self.general_error_policy,
                        output_routes,
                        resource,
                        resource_version: *resource_version,
                        file,
                        program: &compiled_input_program.program,
                        prepared,
                        session,
                        materialized_values: &materialized_values,
                        execution_now,
                    }
                    .admit(batch)
                    .await;
                }
                RelayProcessorOperationNode::WasmProcessor {
                    output_routes,
                    resource,
                    resource_version,
                    file,
                    limits,
                    rejected_state_policy,
                    compiled,
                    instance,
                    replicated_state,
                    ack_map,
                    next_ack_token,
                    pending,
                    state_reset,
                } => {
                    pending.push(batch);
                    flush_branch_wasm_processor(
                        WasmFlushContext {
                            branch,
                            node_kind: self.kind,
                            processor: &self.processor,
                            general_error_policy: &self.general_error_policy,
                            input_relays: &self.input_relays,
                            output_routes,
                            resource,
                            resource_version: *resource_version,
                            file,
                            limits: *limits,
                            rejected_state_policy: *rejected_state_policy,
                            replicated_state,
                            execution_now,
                        },
                        compiled,
                        instance,
                        ack_map,
                        next_ack_token,
                        pending,
                        state_reset,
                    )
                    .await;
                }
            }
        })
    }

    pub(super) fn tick<'a>(
        &'a mut self,
        branch: &'a mut BranchRuntime,
        snapshot: &'a DomainExecutionSnapshot,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let now = snapshot.now();
            self.flush_due_collected_inputs(branch, snapshot).await;
            flush_due_processor_outputs(
                ProcessorOutputDispatchContext {
                    branch,
                    node_kind: self.kind,
                    entity_kind: self.kind,
                    processor: &self.processor,
                    general_error_policy: &self.general_error_policy,
                    materialized_state: ProcessorMaterializedState::ResolvedAtDispatch(
                        &self.materialized_state,
                    ),
                    execution_now: now,
                },
                self.operation.output_routes_mut(),
                now,
            )
            .await;
            let domain_clock = branch.domain_clock.clone();
            match &mut self.operation {
                RelayProcessorOperationNode::Deduplicator { .. } => {}
                RelayProcessorOperationNode::WindowProcessor {
                    output_routes,
                    width_messages,
                    step_messages,
                    width_duration,
                    step_duration,
                    plan,
                    compiled_aggregates,
                    state,
                    replicated_state,
                    ..
                } => {
                    let changed = flush_ready_window_processor(
                        WindowFlushContext {
                            node_kind: self.kind,
                            processor: &self.processor,
                            general_error_policy: &self.general_error_policy,
                            branch,
                            output_routes,
                            materialized_state: &self.materialized_state,
                            execution_now: now,
                        },
                        state,
                        plan,
                        compiled_aggregates,
                        WindowBounds {
                            width_messages: *width_messages,
                            step_messages: *step_messages,
                            width_duration: *width_duration,
                            step_duration: *step_duration,
                        },
                        now,
                    )
                    .await;
                    if changed {
                        replicated_state.generations.mark_live_dirty();
                    }
                }
                // A route of these processors holds already-computed output, which the routes'
                // own due flush above releases.
                RelayProcessorOperationNode::Junction { .. }
                | RelayProcessorOperationNode::Inferencer { .. } => {}
                RelayProcessorOperationNode::Reorderer {
                    output_routes,
                    max_time,
                    output_buffers,
                    ..
                } => {
                    let mut due_outputs = Vec::new();
                    for (output_index, output_buffer) in output_buffers.iter().enumerate() {
                        if output_buffer.is_empty() {
                            continue;
                        }
                        let max_time_due =
                            output_buffer
                                .first_received_at()
                                .is_some_and(|received_at| {
                                    checked_add_duration_to_timestamp(received_at, *max_time) <= now
                                });
                        let flush_due = match output_routes.routes[output_index]
                            .flush_deadline_due(&domain_clock, snapshot)
                        {
                            Ok(due) => due,
                            Err(error) => {
                                branch.runtime.handle_internal_processor_error_for_acks(
                                    &branch.domain,
                                    self.kind,
                                    &self.processor,
                                    &self.general_error_policy,
                                    output_buffer.acks(),
                                    &error.change_context(RouteOutputError::InspectFlushDeadline {
                                        relay: output_routes.routes[output_index].relay.clone(),
                                    }),
                                );
                                output_routes.routes[output_index].clear_flush_timer();
                                continue;
                            }
                        };
                        if max_time_due || flush_due {
                            due_outputs.push(output_index);
                        }
                    }
                    for output_index in due_outputs {
                        flush_branch_reorderer_output(
                            ReordererFlushContext {
                                branch,
                                node_kind: self.kind,
                                processor: &self.processor,
                                general_error_policy: &self.general_error_policy,
                                output_routes,
                                materialized_state: &self.materialized_state,
                                execution_now: now,
                            },
                            &mut output_buffers[output_index],
                            output_index,
                        )
                        .await;
                    }
                }
                RelayProcessorOperationNode::Correlator {
                    max_time,
                    timeout_policy,
                    state,
                    ..
                } => {
                    let timed_out = {
                        let mut timed_out = Vec::new();

                        let mut left_remaining = Vec::new();
                        for entry in std::mem::take(&mut state.pending_left) {
                            if checked_add_duration_to_timestamp(entry.received_at, *max_time)
                                <= now
                            {
                                timed_out.push((timeout_policy.left.clone(), entry.message));
                            } else {
                                left_remaining.push(entry);
                            }
                        }
                        state.pending_left = left_remaining;

                        let mut right_remaining = Vec::new();
                        for entry in std::mem::take(&mut state.pending_right) {
                            if checked_add_duration_to_timestamp(entry.received_at, *max_time)
                                <= now
                            {
                                timed_out.push((timeout_policy.right.clone(), entry.message));
                            } else {
                                right_remaining.push(entry);
                            }
                        }
                        state.pending_right = right_remaining;

                        timed_out
                    };
                    for (action, message) in timed_out {
                        handle_correlator_timeout_action(
                            CorrelatorTimeoutContext {
                                branch,
                                node_kind: self.kind,
                                processor: &self.processor,
                                general_error_policy: &self.general_error_policy,
                                execution_now: now,
                            },
                            &action,
                            message,
                        )
                        .await;
                    }
                }
                RelayProcessorOperationNode::WasmProcessor {
                    output_routes,
                    instance,
                    replicated_state,
                    ack_map,
                    state_reset,
                    ..
                } => {
                    let Some(live) = instance.as_mut() else {
                        return;
                    };
                    let due_timeouts = live.guest.take_due_timeout_requests(now);
                    if due_timeouts.is_empty() {
                        return;
                    }
                    if output_routes.routes.is_empty() {
                        for (_, context) in std::mem::take(ack_map) {
                            context.acks.no_ack(format!(
                                "wasm processor '{}' has no output destinations",
                                self.processor.as_str()
                            ));
                        }
                        return;
                    }
                    let Some(schemas) = wasm_guest_call_schemas(
                        branch,
                        &self.processor,
                        &self.input_relays,
                        output_routes,
                        ack_map,
                    ) else {
                        return;
                    };
                    let output_key = branch.key.clone();
                    // Every timeout callback is completed by its own checkpoint, so a later
                    // callback that ends the instance never takes the decisions of an earlier one,
                    // which no checkpoint has covered yet, down with it.
                    for timeout in due_timeouts {
                        nervix_primitives::task::consume_budget().await;
                        let Some(live) = instance.as_mut() else {
                            // A callback before this one ended the instance, and the timeouts it
                            // had requested ended with it.
                            break;
                        };
                        let timeout_result = live
                            .guest
                            .on_timeout_in_context(
                                timeout.handle,
                                nervix_wasm::WasmExecutionContext::new(now),
                            )
                            .await;
                        // The request belongs to the callback that made it, whether or not the
                        // callback then failed, so it is taken before the result decides anything.
                        let requested_lifetime = live.guest.take_requested_state_reset();
                        if requested_lifetime.is_reset_requested() {
                            request_wasm_guest_state_reset(
                                WasmGuestStateResetContext {
                                    branch,
                                    processor: &self.processor,
                                    replicated_state,
                                },
                                timeout_result,
                                instance,
                                ack_map,
                                state_reset,
                            );
                            break;
                        }
                        let mut holds = WasmCheckpointHolds::default();
                        match timeout_result {
                            Ok(outputs) => {
                                let dispatch = dispatch_wasm_output_envelopes(
                                    WasmOutputContext {
                                        branch: &mut *branch,
                                        node_kind: self.kind,
                                        processor: &self.processor,
                                        general_error_policy: &self.general_error_policy,
                                        output_routes: &mut *output_routes,
                                        input_schema: &schemas.input,
                                        output_schemas: &schemas.outputs,
                                        key: &output_key,
                                        module: &instance
                                            .as_ref()
                                            .verified(
                                                "the let-else above found this branch's instance, \
                                                 and only a completed callback ends it",
                                            )
                                            .module,
                                        callback: WasmCallbackOutput::Timeout,
                                        execution_now: now,
                                    },
                                    outputs,
                                    ack_map,
                                    &mut holds,
                                )
                                .await;
                                if let Err(error) = dispatch {
                                    branch.runtime.handle_internal_processor_error_for_acks(
                                        &branch.domain,
                                        self.kind,
                                        &self.processor,
                                        &self.general_error_policy,
                                        holds.acks(),
                                        &error,
                                    );
                                }
                            }
                            Err(error) => {
                                let reporting = WasmCallbackReporting {
                                    runtime: &branch.runtime,
                                    domain: &branch.domain,
                                    node_kind: self.kind,
                                    processor: &self.processor,
                                    general_error_policy: &self.general_error_policy,
                                };
                                reporting.fail_callback(error, instance, ack_map, &mut holds);
                            }
                        }
                        let reporting = WasmCallbackReporting {
                            runtime: &branch.runtime,
                            domain: &branch.domain,
                            node_kind: self.kind,
                            processor: &self.processor,
                            general_error_policy: &self.general_error_policy,
                        };
                        reporting
                            .complete_callback(
                                &self.remote_ack_timing,
                                replicated_state,
                                instance,
                                ack_map,
                                holds,
                                now,
                            )
                            .await;
                    }
                }
            }
        })
    }

    pub(super) fn flush_route_buffers<'a>(
        &'a mut self,
        branch: &'a mut BranchRuntime,
        execution_now: Timestamp,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let node_kind = self.kind;
            let processor = &self.processor;
            let general_error_policy = &self.general_error_policy;
            let materialized_state = &self.materialized_state;
            flush_all_processor_outputs(
                ProcessorOutputDispatchContext {
                    branch,
                    node_kind,
                    entity_kind: node_kind,
                    processor,
                    general_error_policy,
                    materialized_state: ProcessorMaterializedState::ResolvedAtDispatch(
                        materialized_state,
                    ),
                    execution_now,
                },
                self.operation.output_routes_mut(),
            )
            .await;
        })
    }

    /// Asks a WASM guest to release the output it is still buffering, because the host is
    /// quiescing this branch for a handoff or shutdown.
    ///
    /// Native processors buffer inside runtime-owned route state that the caller force-flushes
    /// directly; a guest owns its own buffering, so the host has to ask before it can conclude the
    /// branch has drained.
    pub(super) fn flush_guest_buffers<'a>(
        &'a mut self,
        branch: &'a mut BranchRuntime,
        execution_now: Timestamp,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let RelayProcessorOperationNode::WasmProcessor {
                output_routes,
                instance,
                replicated_state,
                ack_map,
                state_reset,
                ..
            } = &mut self.operation
            else {
                return;
            };
            if instance.is_none() {
                return;
            }
            if output_routes.routes.is_empty() {
                return;
            }
            let Some(schemas) = wasm_guest_call_schemas(
                branch,
                &self.processor,
                &self.input_relays,
                output_routes,
                ack_map,
            ) else {
                return;
            };
            let live = instance
                .as_mut()
                .verified("the is_none check above returned unless this branch holds an instance");
            let flush_result = live
                .guest
                .flush_in_context(nervix_wasm::WasmExecutionContext::new(execution_now))
                .await;
            // The request belongs to the callback that made it, whether or not the callback then
            // failed, so it is taken before the result decides anything.
            let requested_lifetime = live.guest.take_requested_state_reset();
            if requested_lifetime.is_reset_requested() {
                request_wasm_guest_state_reset(
                    WasmGuestStateResetContext {
                        branch,
                        processor: &self.processor,
                        replicated_state,
                    },
                    flush_result,
                    instance,
                    ack_map,
                    state_reset,
                );
                return;
            }
            let mut holds = WasmCheckpointHolds::default();
            match flush_result {
                // A flush that emits nothing decides no input, so no acknowledgement waits for a
                // checkpoint of it. Draining asks every branch to flush again and again, and a
                // checkpoint of each empty flush would synchronize storage for nothing.
                Ok(outputs) if outputs.is_empty() => return,
                Ok(outputs) => {
                    let output_key = branch.key.clone();
                    let dispatch = dispatch_wasm_output_envelopes(
                        WasmOutputContext {
                            branch: &mut *branch,
                            node_kind: self.kind,
                            processor: &self.processor,
                            general_error_policy: &self.general_error_policy,
                            output_routes,
                            input_schema: &schemas.input,
                            output_schemas: &schemas.outputs,
                            key: &output_key,
                            module: &instance
                                .as_ref()
                                .verified(
                                    "the is_none check above returned unless this branch holds an \
                                     instance",
                                )
                                .module,
                            callback: WasmCallbackOutput::QuiesceFlush,
                            execution_now,
                        },
                        outputs,
                        ack_map,
                        &mut holds,
                    )
                    .await;
                    if let Err(error) = dispatch {
                        branch.runtime.handle_internal_processor_error_for_acks(
                            &branch.domain,
                            self.kind,
                            &self.processor,
                            &self.general_error_policy,
                            holds.acks(),
                            &error,
                        );
                    }
                }
                Err(error) => {
                    let reporting = WasmCallbackReporting {
                        runtime: &branch.runtime,
                        domain: &branch.domain,
                        node_kind: self.kind,
                        processor: &self.processor,
                        general_error_policy: &self.general_error_policy,
                    };
                    reporting.fail_callback(error, instance, ack_map, &mut holds);
                }
            }
            let reporting = WasmCallbackReporting {
                runtime: &branch.runtime,
                domain: &branch.domain,
                node_kind: self.kind,
                processor: &self.processor,
                general_error_policy: &self.general_error_policy,
            };
            reporting
                .complete_callback(
                    &self.remote_ack_timing,
                    replicated_state,
                    instance,
                    ack_map,
                    holds,
                    execution_now,
                )
                .await;
        })
    }

    /// Publish the live state this branch task owns for everything outside the task to read.
    pub(super) fn snapshot_live_state(
        &mut self,
        branch: &mut BranchRuntime,
    ) -> error_stack::Result<(), ProcessorLiveStateError> {
        match &mut self.operation {
            RelayProcessorOperationNode::Deduplicator { keyspace, .. } => {
                keyspace.publish();
                Ok(())
            }
            RelayProcessorOperationNode::WindowProcessor {
                plan,
                state,
                replicated_state,
                ..
            } => {
                if !replicated_state.generations.is_live_dirty() {
                    return Ok(());
                }
                if let Err(error) =
                    snapshot_window_processor_live_state(&self.processor, replicated_state, state)
                {
                    branch.runtime.handle_internal_processor_error_for_acks(
                        &branch.domain,
                        self.kind,
                        &self.processor,
                        &self.general_error_policy,
                        state.entries.iter().map(|entry| &entry.message.acks),
                        &error,
                    );
                    state.clear(plan);
                    replicated_state.generations.mark_live_dirty();
                    return Err(error.change_context(ProcessorLiveStateError {
                        branch: BranchScope::from(&branch.key),
                    }));
                }
                Ok(())
            }
            RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Reorderer { .. }
            | RelayProcessorOperationNode::Correlator { .. }
            | RelayProcessorOperationNode::Inferencer { .. }
            | RelayProcessorOperationNode::WasmProcessor { .. } => Ok(()),
        }
    }

    pub(super) async fn checkpoint_live_state(
        &mut self,
        branch: &mut BranchRuntime,
        execution_now: Timestamp,
        purpose: ProcessorCheckpointPurpose,
    ) -> OwnershipHandoffResult<()> {
        match &mut self.operation {
            RelayProcessorOperationNode::Inferencer { session, .. } => {
                if let Some(carried) = session.carried() {
                    carried.publish();
                }
                Ok(())
            }
            RelayProcessorOperationNode::Deduplicator { keyspace, .. } => {
                keyspace.publish();
                Ok(())
            }
            RelayProcessorOperationNode::WindowProcessor {
                state,
                replicated_state,
                ..
            } => {
                if !replicated_state.generations.is_live_dirty() {
                    return Ok(());
                }
                snapshot_window_processor_live_state(&self.processor, replicated_state, state)
                    .map_err(|error| OwnershipHandoffError::checkpoint(format!("{error:#}")))
            }
            RelayProcessorOperationNode::WasmProcessor {
                instance,
                replicated_state,
                ..
            } => {
                let Some(live) = instance.as_mut() else {
                    return Ok(());
                };
                match purpose {
                    ProcessorCheckpointPurpose::BackupCut => Ok(()),
                    ProcessorCheckpointPurpose::OwnershipHandoff => {
                        checkpoint_wasm_guest_state(
                            &branch.runtime,
                            &self.processor,
                            replicated_state,
                            live,
                            execution_now,
                        )
                        .await
                    }
                }
            }
            _ => Ok(()),
        }
    }

    pub(super) fn spawn_snapshot_task(
        &self,
        runtime: &Runtime,
        shutdown_tx: &watch::Sender<bool>,
    ) -> SpawnedSnapshotTask {
        let published = match &self.operation {
            RelayProcessorOperationNode::Deduplicator { keyspace, .. } => {
                PublishedBranchState::Deduplicator(keyspace.state().clone())
            }
            RelayProcessorOperationNode::WindowProcessor {
                replicated_state, ..
            } => PublishedBranchState::WindowProcessor(replicated_state.clone()),
            RelayProcessorOperationNode::Inferencer { session, .. } => {
                let Some(carried) = session.carried() else {
                    return SpawnedSnapshotTask {
                        task: None,
                        requests: None,
                    };
                };
                PublishedBranchState::Inferencer(carried.publication().clone())
            }
            RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Reorderer { .. }
            | RelayProcessorOperationNode::Correlator { .. }
            | RelayProcessorOperationNode::WasmProcessor { .. } => {
                return SpawnedSnapshotTask {
                    task: None,
                    requests: None,
                };
            }
        };
        let (request_tx, request_rx) = mpsc::channel(PROCESSOR_REQUEST_CAPACITY);
        let task = if let RelayProcessorOperationNode::Inferencer { session, .. } = &self.operation
            && let Some(carried) = session.carried()
        {
            runtime.spawn_published_branch_state_snapshot_task(
                shutdown_tx,
                published,
                request_tx,
                carried.metrics(),
            )
        } else {
            runtime.spawn_published_branch_state_snapshot_task(
                shutdown_tx,
                published,
                request_tx,
                (),
            )
        };
        let requests = task.is_some().then_some(request_rx);
        SpawnedSnapshotTask { task, requests }
    }

    pub(super) fn next_deadline(&self) -> Option<Timestamp> {
        match &self.operation {
            RelayProcessorOperationNode::Deduplicator { .. } => None,
            RelayProcessorOperationNode::WindowProcessor {
                width_duration,
                state,
                ..
            } => window_next_deadline(state, *width_duration),
            RelayProcessorOperationNode::Junction { .. } => None,
            RelayProcessorOperationNode::Reorderer {
                max_time,
                output_buffers,
                ..
            } => output_buffers
                .iter()
                .filter_map(ReordererOutputBuffer::first_received_at)
                .map(|received_at| checked_add_duration_to_timestamp(received_at, *max_time))
                .min(),
            RelayProcessorOperationNode::Correlator {
                max_time, state, ..
            } => state
                .pending_left
                .iter()
                .chain(state.pending_right.iter())
                .map(|entry| checked_add_duration_to_timestamp(entry.received_at, *max_time))
                .min(),
            RelayProcessorOperationNode::Inferencer { .. } => None,
            RelayProcessorOperationNode::WasmProcessor { instance, .. } => {
                wasm_instance_next_deadline(instance.as_deref())
            }
        }
    }

    pub(super) fn buffer_deadlines(&self) -> Vec<BranchBufferDeadline> {
        self.input_collectors
            .values()
            .filter_map(RuntimeInputCollector::deadline)
            .chain(self.operation.output_routes().buffer_deadlines())
            .collect()
    }

    pub(super) fn buffer_deadline_due(
        &self,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<bool> {
        for collector in self.input_collectors.values() {
            if collector.is_due(clock, snapshot)? {
                return Ok(true);
            }
        }
        for output in &self.operation.output_routes().routes {
            if output.flush_timer.is_due(clock, snapshot)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use nervix_models::{
        CorrelationTimeoutAction, CorrelationTimeoutPolicy, CorrelatorMatchPolicy, ParseAsType,
    };
    use nervix_primitives::sync::broadcast;

    use super::*;
    use crate::{
        runtime::RuntimeEvent,
        runtime_ack::{AckOutcome, AckSet},
        runtime_schema::{RuntimeValue, test_runtime_row},
    };

    /// A branch of the test domain whose one processor, `node`, reads relay `incoming` as a test
    /// shapes it, with the runtime's events subscribed before the branch runs anything.
    struct OneProcessorBranch {
        runtime: Runtime,
        domain: DomainName,
        branch: BranchRuntime,
        events: broadcast::Receiver<RuntimeEvent>,
    }

    impl OneProcessorBranch {
        async fn new(shape: impl FnOnce(&mut RelayProcessorTemplate)) -> Self {
            Self::with_runtime(Runtime::default(), shape).await
        }

        async fn with_runtime(
            runtime: Runtime,
            shape: impl FnOnce(&mut RelayProcessorTemplate),
        ) -> Self {
            let domain = domain("default");
            install_unpaced_test_domain(&runtime, &domain);
            let node = named::<ModelName>("node");
            let mut template = junction_branch_template(node.as_str(), "incoming");
            let processor = template
                .processors
                .get_mut(&node)
                .assured("the fixture declares its one processor");
            shape(processor);
            if processor.kind == ModelKind::Deduplicator {
                publish_state_identity(
                    &runtime,
                    &domain,
                    processor.kind,
                    processor.processor.clone(),
                );
            }
            let mut branch = template
                .instantiate(
                    &runtime,
                    &domain,
                    None,
                    1,
                    &RetainedStateOpening::OnNodeExecutor,
                )
                .await
                .assured("the branch instantiates on the test domain")
                .into_inner();
            branch
                .refresh_domain_routing()
                .assured("the test domain publishes its routing");
            let events = runtime.subscribe_events();
            Self {
                runtime,
                domain,
                branch,
                events,
            }
        }

        /// Publishes `schemas` as the relay schemas of the test domain's routing.
        fn route_schemas(&self, schemas: Vec<(&str, Arc<CompiledSchema>)>) {
            let routing = self
                .runtime
                .inner
                .domain_routings
                .get(&self.domain)
                .assured("the test domain publishes its routing")
                .clone();
            let relay_schemas = schemas
                .into_iter()
                .map(|(relay, schema)| (named::<RelayName>(relay), schema))
                .collect();
            routing.store(StdArc::new(DomainRoutingSnapshot {
                relay_schemas,
                ..DomainRoutingSnapshot::default()
            }));
        }

        /// Stops the generation of the domain clock the branch was bound to.
        fn stop_clock(&self) {
            self.runtime
                .domain_clock_lifecycle(&self.domain)
                .assured("the test domain installs its clock")
                .stop(0);
        }

        async fn hand(&mut self, batch: RelayRecordBatch) {
            self.branch
                .execute_processor_input(&named("node"), &named("incoming"), batch)
                .await;
        }

        async fn reported(&mut self) -> String {
            let RuntimeEvent::Error(message) = self
                .events
                .recv()
                .await
                .assured("the processor reports the failure to the node's observers");
            message.message
        }
    }

    fn value_batch(acks: AckSet) -> RelayRecordBatch {
        RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            None,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
            acks,
        )
        .assured("one test row forms a relay batch")
    }

    #[nervix_primitives::test]
    async fn accepted_work_deduplicator_retains_keys_without_reporting_worker_pressure() {
        let executor = single_worker_executor();
        let runtime = Runtime::with_environment(
            RuntimeEnvironment::transient(executor.clone()),
            RuntimeSettings::default(),
        )
        .assured("the test executor is valid");
        let mut node = OneProcessorBranch::with_runtime(runtime, |processor| {
            processor.kind = ModelKind::Deduplicator;
            let keys = vec![expression("input.value")];
            let program = compile_deduplicator_key_program(
                &named("node"),
                &[named("incoming")],
                &keys,
                test_schema(&[("value", ParseAsType::I64)]).arrow_schema(),
                None,
                offloaded_vm_settings(),
            )
            .assured("the deduplicator key compiles");
            processor.operation = RelayProcessorOperationTemplate::Deduplicator {
                output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
                deduplicate_on: keys,
                max_time: Duration::from_secs(60),
                compiled_key_program: Some(program),
            };
        })
        .await;
        let (acks, completed) = AckSet::root();
        accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuClass::Data,
            node.hand(accepted_large_value_batch(acks)),
        )
        .await;
        assert_no_runtime_events(&mut node.events).await;
        assert_eq!(
            nervix_primitives::time::timeout(Duration::from_secs(5), completed.wait())
                .await
                .assured("the input finishes after admission"),
            AckOutcome::Ack
        );
        let processor = node
            .branch
            .processors
            .get_mut(&named::<ModelName>("node"))
            .assured("the branch still owns its processor");
        let RelayProcessorOperationNode::Deduplicator { keyspace, .. } = &mut processor.operation
        else {
            panic!("the fixture installs a deduplicator");
        };
        assert!(
            !keyspace.reserve_new_key(
                DeduplicatorKey::new(vec![ReorderKeyPart::Int64(1)]),
                node.branch
                    .domain_clock
                    .snapshot()
                    .assured("the domain is running")
                    .now(),
                Duration::from_secs(60)
            )
        );
    }

    /// One input row of a key test: an optional `region` and a `value` that the second key part
    /// divides by `divisor`, so a zero divisor fails that key part on this row alone.
    struct KeyedRow {
        region: Option<&'static str>,
        value: i64,
        divisor: i64,
    }

    /// The key parts of every key test, in written order: a field that may hold null, and a
    /// division that fails on a zero divisor.
    fn keyed_row_keys() -> Vec<nervix_models::Expression> {
        vec![
            expression("input.region"),
            expression("input.value / input.divisor"),
        ]
    }

    fn keyed_row_schema() -> Arc<CompiledSchema> {
        test_optional_schema(&[
            OptionalTestField {
                name: "region",
                ty: ParseAsType::String,
                optional: true,
            },
            OptionalTestField {
                name: "value",
                ty: ParseAsType::I64,
                optional: false,
            },
            OptionalTestField {
                name: "divisor",
                ty: ParseAsType::I64,
                optional: false,
            },
        ])
    }

    /// One batch of `rows`, each with an acknowledgement root of its own, and the completions of
    /// those roots in row order.
    fn keyed_batch(rows: &[KeyedRow]) -> (RelayRecordBatch, Vec<AckCompletion>) {
        let schema = keyed_row_schema();
        let mut regions = Vec::with_capacity(rows.len());
        let mut values = Vec::with_capacity(rows.len());
        let mut divisors = Vec::with_capacity(rows.len());
        let mut acks = Vec::with_capacity(rows.len());
        let mut completions = Vec::with_capacity(rows.len());
        for row in rows {
            regions.push(row.region);
            values.push(row.value);
            divisors.push(row.divisor);
            let (set, completion) = AckSet::root();
            acks.push(set);
            completions.push(completion);
        }
        let columns: Vec<arrow_array::ArrayRef> = vec![
            StdArc::new(arrow_array::StringArray::from(regions)),
            StdArc::new(arrow_array::Int64Array::from(values)),
            StdArc::new(arrow_array::Int64Array::from(divisors)),
        ];
        let record_batch = arrow_array::RecordBatch::try_new(schema.arrow_schema(), columns)
            .assured("the columns follow the test schema field by field");
        let runtime_batch =
            RuntimeRecordBatch::from_record_batch(schema.arrow_schema(), record_batch)
                .assured("the batch was built from the schema it is checked against");
        let metadata =
            RecordMetadataColumns::from_rows(rows.iter().map(|_| RuntimeRecordMetadata::test()));
        let batch = RelayRecordBatch::from_runtime_batch(schema, None, runtime_batch, metadata, acks)
            .assured("every row has its acknowledgement and metadata");
        (batch, completions)
    }

    /// The outcome of every row's acknowledgement, in row order, once each has resolved.
    async fn outcomes(completions: Vec<AckCompletion>) -> Vec<AckOutcome> {
        let mut outcomes = Vec::with_capacity(completions.len());
        for completion in completions {
            let outcome = nervix_primitives::time::timeout(Duration::from_secs(5), completion.wait())
                .await
                .assured("every row of the batch resolves while the processor handles it");
            outcomes.push(outcome);
        }
        outcomes
    }

    /// Whether `outcome` refuses its row with the division-by-zero side error of `program`, the
    /// node and key clause that names it, as every side error's message does.
    fn refused_for_division_by_zero(outcome: &AckOutcome, program: &str) -> bool {
        let AckOutcome::NoAck(reason) = outcome else {
            return false;
        };
        reason.starts_with(&format!("{program} side error division_by_zero: "))
    }

    #[nervix_primitives::test]
    async fn a_row_whose_deduplication_key_fails_is_refused_alone_and_a_null_key_part_stays_a_key() {
        let mut node = OneProcessorBranch::new(|processor| {
            processor.kind = ModelKind::Deduplicator;
            let keys = keyed_row_keys();
            let program = compile_deduplicator_key_program(
                &named("node"),
                &[named("incoming")],
                &keys,
                keyed_row_schema().arrow_schema(),
                None,
                nervix_vm::VmSettings::default(),
            )
            .assured("the deduplicator key compiles");
            processor.operation = RelayProcessorOperationTemplate::Deduplicator {
                output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
                deduplicate_on: keys,
                max_time: Duration::from_secs(60),
                compiled_key_program: Some(program),
            };
        })
        .await;
        let (batch, completions) = keyed_batch(&[
            // Key [null, 2]: a null part is a value, so the row is kept and remembered.
            KeyedRow {
                region: None,
                value: 4,
                divisor: 2,
            },
            // The second part fails.
            KeyedRow {
                region: None,
                value: 6,
                divisor: 0,
            },
            // A repeat of the first row, dropped as a duplicate.
            KeyedRow {
                region: None,
                value: 4,
                divisor: 2,
            },
            // Another record whose second part fails: never a repeat of the earlier failure.
            KeyedRow {
                region: None,
                value: 8,
                divisor: 0,
            },
            KeyedRow {
                region: Some("west"),
                value: 9,
                divisor: 3,
            },
        ]);

        node.hand(batch).await;

        let outcomes = outcomes(completions).await;
        assert_eq!(outcomes[0], AckOutcome::Ack, "{outcomes:?}");
        assert_eq!(outcomes[2], AckOutcome::Ack, "{outcomes:?}");
        assert_eq!(outcomes[4], AckOutcome::Ack, "{outcomes:?}");
        for failed in [1, 3] {
            assert!(
                refused_for_division_by_zero(&outcomes[failed], "deduplicator 'node' DEDUPLICATE ON"),
                "row {failed} must fail alone with its key's error: {outcomes:?}"
            );
        }
        for _ in [1, 3] {
            let reported = node.reported().await;
            assert!(
                reported.starts_with(
                    "deduplicator 'node' message error in domain 'default': deduplicator 'node' \
                     DEDUPLICATE ON side error division_by_zero: "
                ),
                "{reported}"
            );
        }
        let now = node
            .branch
            .domain_clock
            .snapshot()
            .assured("the domain is running")
            .now();
        let processor = node
            .branch
            .processors
            .get_mut(&named::<ModelName>("node"))
            .assured("the branch still owns its processor");
        let RelayProcessorOperationNode::Deduplicator { keyspace, .. } = &mut processor.operation
        else {
            panic!("the fixture installs a deduplicator");
        };
        let remembered = |parts: Vec<ReorderKeyPart>| DeduplicatorKey::new(parts);
        assert!(
            !keyspace.reserve_new_key(
                remembered(vec![ReorderKeyPart::Null, ReorderKeyPart::Int64(2)]),
                now,
                Duration::from_secs(60)
            ),
            "a key with a null part is remembered like any other key"
        );
        assert!(
            !keyspace.reserve_new_key(
                remembered(vec![
                    ReorderKeyPart::Utf8("west".to_string()),
                    ReorderKeyPart::Int64(3)
                ]),
                now,
                Duration::from_secs(60)
            ),
            "the row after the failures keeps its key"
        );
        assert!(
            keyspace.reserve_new_key(
                remembered(vec![ReorderKeyPart::Null, ReorderKeyPart::Null]),
                now,
                Duration::from_secs(60)
            ),
            "a failed key reserves nothing, not even a key of nulls"
        );
    }

    #[nervix_primitives::test]
    async fn a_row_whose_order_key_fails_is_refused_alone_and_never_held() {
        let mut node = OneProcessorBranch::new(|processor| {
            processor.kind = ModelKind::Reorderer;
            let order_by = keyed_row_keys();
            let program = compile_reorderer_program(
                &named("node"),
                &[named("incoming")],
                &order_by,
                keyed_row_schema().arrow_schema(),
                None,
                nervix_vm::VmSettings::default(),
            )
            .assured("the reorderer key compiles");
            processor.operation = RelayProcessorOperationTemplate::Reorderer {
                output_routes: RelayProcessorOutputsTemplate {
                    routes: vec![RelayProcessorOutputTemplate {
                        output_relay: named("ordered"),
                        construction: nervix_models::RouteConstruction::default(),
                        // The route holds what it takes for longer than the test runs.
                        flush_policy: Some(RuntimeFlushPolicy::Each {
                            interval: Duration::from_secs(3600),
                            max_batch_size: 1024 * 1024,
                        }),
                        compiled_program: None,
                    }],
                },
                order_by,
                max_time: Duration::from_secs(3600),
                compiled_program: Some(program),
            };
        })
        .await;
        let (batch, mut completions) = keyed_batch(&[
            KeyedRow {
                region: None,
                value: 6,
                divisor: 0,
            },
            KeyedRow {
                region: None,
                value: 4,
                divisor: 2,
            },
            KeyedRow {
                region: Some("west"),
                value: 9,
                divisor: 3,
            },
            KeyedRow {
                region: None,
                value: 8,
                divisor: 0,
            },
        ]);
        let held = vec![completions.remove(2), completions.remove(1)];

        node.hand(batch).await;

        let refused = outcomes(completions).await;
        for outcome in &refused {
            assert!(
                refused_for_division_by_zero(outcome, "reorderer 'node' BY"),
                "a row whose order key fails is refused alone: {refused:?}"
            );
        }
        for _ in &refused {
            let reported = node.reported().await;
            assert!(
                reported.starts_with(
                    "reorderer 'node' message error in domain 'default': reorderer 'node' BY \
                     side error division_by_zero: "
                ),
                "{reported}"
            );
        }
        let processor = node
            .branch
            .processors
            .get_mut(&named::<ModelName>("node"))
            .assured("the branch still owns its processor");
        let RelayProcessorOperationNode::Reorderer { output_buffers, .. } = &mut processor.operation
        else {
            panic!("the fixture installs a reorderer");
        };
        assert_eq!(
            output_buffers
                .iter()
                .map(ReordererOutputBuffer::held_rows)
                .sum::<u64>(),
            2,
            "only the rows whose order key computed wait for release"
        );
        // The held rows resolve only when their route releases them, which this test never asks.
        drop(held);
    }

    fn text_batch(acks: AckSet) -> RelayRecordBatch {
        RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::String)]),
            None,
            test_runtime_row([("value".to_string(), RuntimeValue::String("one".to_string()))]),
            acks,
        )
        .assured("one test row forms a relay batch")
    }

    /// Hands one batch to a branch whose one processor `shape` configures, and returns the runtime
    /// event the processor reported together with the outcome of the batch's acknowledgements.
    async fn report_of_one_batch(
        shape: impl FnOnce(&mut RelayProcessorTemplate),
    ) -> (String, AckOutcome) {
        let mut node = OneProcessorBranch::new(shape).await;
        let (acks, completion) = AckSet::root();
        node.hand(value_batch(acks)).await;
        (node.reported().await, completion.wait().await)
    }

    /// A route that passes its input unchanged to `relay`, without a program or a flush policy.
    fn pass_through_route(relay: &str) -> RelayProcessorOutputTemplate {
        RelayProcessorOutputTemplate {
            output_relay: named(relay),
            construction: nervix_models::RouteConstruction::default(),
            flush_policy: None,
            compiled_program: None,
        }
    }

    fn junction_to(relay: &str) -> RelayProcessorOperationTemplate {
        RelayProcessorOperationTemplate::Junction {
            output_routes: RelayProcessorOutputsTemplate {
                routes: vec![pass_through_route(relay)],
            },
        }
    }

    fn correlator(left: &str, right: &str) -> RelayProcessorOperationTemplate {
        RelayProcessorOperationTemplate::Correlator {
            output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
            left_relays: vec![named(left)],
            right_relays: vec![named(right)],
            correlate_where: expression("left.value = right.value"),
            match_policy: CorrelatorMatchPolicy::Latest,
            max_time: Duration::from_secs(60),
            timeout_policy: CorrelationTimeoutPolicy {
                left: CorrelationTimeoutAction::Drop,
                right: CorrelationTimeoutAction::Drop,
            },
            compiled_where_program: None,
            compiled_output_programs: Vec::new(),
        }
    }

    #[nervix_primitives::test]
    async fn an_input_filter_without_its_program_fails_the_batch_as_an_internal_error() {
        let (message, outcome) = report_of_one_batch(|processor| {
            processor
                .from_where
                .insert(named("incoming"), expression("input.value > 0"));
        })
        .await;

        let expected = "junction 'node' internal error in domain 'default': the FROM WHERE \
                        program is not prepared";
        assert_eq!(message, expected);
        assert_eq!(outcome, AckOutcome::NoAck(expected.to_string()));
    }

    #[nervix_primitives::test]
    async fn a_reorderer_without_its_by_program_fails_the_batch_as_an_internal_error() {
        let (message, outcome) = report_of_one_batch(|processor| {
            processor.kind = ModelKind::Reorderer;
            processor.operation = RelayProcessorOperationTemplate::Reorderer {
                output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
                order_by: Vec::new(),
                max_time: Duration::from_secs(60),
                compiled_program: None,
            };
        })
        .await;

        let expected =
            "reorderer 'node' internal error in domain 'default': the BY program is not prepared";
        assert_eq!(message, expected);
        assert_eq!(outcome, AckOutcome::NoAck(expected.to_string()));
    }

    #[nervix_primitives::test]
    async fn a_correlator_input_from_neither_side_fails_the_batch_as_an_internal_error() {
        let (message, outcome) = report_of_one_batch(|processor| {
            processor.kind = ModelKind::Correlator;
            processor.operation = correlator("left_profiles", "right_profiles");
        })
        .await;

        let expected = "correlator 'node' internal error in domain 'default': received input from \
                        relay 'incoming', which is on neither of its sides";
        assert_eq!(message, expected);
        assert_eq!(outcome, AckOutcome::NoAck(expected.to_string()));
    }

    #[nervix_primitives::test]
    async fn a_correlator_without_its_match_program_fails_the_batch_as_an_internal_error() {
        let (message, outcome) = report_of_one_batch(|processor| {
            processor.kind = ModelKind::Correlator;
            processor.operation = correlator("incoming", "right_profiles");
        })
        .await;

        let expected = "correlator 'node' internal error in domain 'default': the CORRELATE WHERE \
                        program is not prepared";
        assert_eq!(message, expected);
        assert_eq!(outcome, AckOutcome::NoAck(expected.to_string()));
    }

    #[nervix_primitives::test]
    async fn a_processor_whose_domain_clock_stopped_fails_the_batch_as_an_internal_error() {
        let mut node = OneProcessorBranch::new(|_| {}).await;
        node.stop_clock();
        let (acks, completion) = AckSet::root();

        node.hand(value_batch(acks)).await;

        let expected = "junction 'node' internal error in domain 'default': could not read the \
                        domain execution time: domain 'default' clock generation 0 is stopped";
        assert_eq!(node.reported().await, expected);
        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck(expected.to_string())
        );
    }

    #[nervix_primitives::test]
    async fn a_route_to_a_relay_without_a_schema_fails_the_batch_as_an_internal_error() {
        let (message, outcome) = report_of_one_batch(|processor| {
            processor.operation = junction_to("outgoing");
        })
        .await;

        let expected = "junction 'node' internal error in domain 'default': stream 'outgoing' \
                        schema is not instantiated in domain 'default'";
        assert_eq!(message, expected);
        assert_eq!(outcome, AckOutcome::NoAck(expected.to_string()));
    }

    #[nervix_primitives::test]
    async fn a_route_whose_relay_needs_a_field_the_input_lacks_fails_the_batch() {
        let mut node = OneProcessorBranch::new(|processor| {
            processor.operation = junction_to("outgoing");
        })
        .await;
        node.route_schemas(vec![(
            "outgoing",
            test_schema(&[("value", ParseAsType::I64), ("note", ParseAsType::String)]),
        )]);
        let (acks, completion) = AckSet::root();

        node.hand(value_batch(acks)).await;

        let message = node.reported().await;
        assert!(
            message.starts_with(
                "junction 'node' internal error in domain 'default': failed to project output \
                 relay 'outgoing': "
            ),
            "{message}"
        );
        assert_eq!(completion.wait().await, AckOutcome::NoAck(message));
    }

    #[nervix_primitives::test]
    async fn a_route_its_branch_cannot_deliver_to_fails_the_batch_as_an_internal_error() {
        let mut node = OneProcessorBranch::new(|processor| {
            processor.operation = junction_to("outgoing");
        })
        .await;
        node.route_schemas(vec![(
            "outgoing",
            test_schema(&[("value", ParseAsType::I64)]),
        )]);
        let (acks, completion) = AckSet::root();

        node.hand(value_batch(acks)).await;

        let expected = "junction 'node' internal error in domain 'default': failed to forward \
                        output to relay 'outgoing'";
        assert_eq!(node.reported().await, expected);
        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck(expected.to_string())
        );
    }

    #[nervix_primitives::test]
    async fn collected_input_that_does_not_concatenate_fails_as_one_internal_error() {
        let mut node = OneProcessorBranch::new(|processor| {
            processor.input_collect_policies.insert(
                named("incoming"),
                RuntimeInputCollectPolicy {
                    interval: Duration::from_secs(60),
                    max_batch_size: None,
                },
            );
        })
        .await;
        let (first, first_completion) = AckSet::root();
        let (second, second_completion) = AckSet::root();
        node.hand(value_batch(first)).await;
        node.hand(text_batch(second)).await;

        node.branch
            .flush_processor_collected_inputs(&named("node"))
            .await;

        let message = node.reported().await;
        assert!(
            message.starts_with(
                "junction 'node' internal error in domain 'default': failed to concatenate \
                 collected input from relay 'incoming': "
            ),
            "{message}"
        );
        assert_eq!(
            first_completion.wait().await,
            AckOutcome::NoAck(message.clone())
        );
        assert_eq!(second_completion.wait().await, AckOutcome::NoAck(message));
    }

    /// A correlator shaped as the registry plans one: its timeout relays are not among its
    /// routes, which name only the relays its matched records are constructed for.
    fn correlator_with_timeout_relays(
        processor: &mut RelayProcessorTemplate,
        timeout_policy: CorrelationTimeoutPolicy,
    ) {
        let value_schema = test_schema(&[("value", ParseAsType::I64)]);
        let where_program = compile_correlator_where_program(
            &named("node"),
            &expression("left.value = right.value"),
            &[named("incoming")],
            value_schema.arrow_schema(),
            &[named("right_profiles")],
            value_schema.arrow_schema(),
            runtime_udf_compile_options(
                None,
                VmCompileOptions {
                    settings: nervix_vm::VmSettings::default(),
                    ..VmCompileOptions::default()
                },
            ),
        )
        .assured("the fixture's CORRELATE WHERE compiles");
        processor.kind = ModelKind::Correlator;
        processor.operation = RelayProcessorOperationTemplate::Correlator {
            output_routes: RelayProcessorOutputsTemplate {
                routes: vec![pass_through_route("paired")],
            },
            left_relays: vec![named("incoming")],
            right_relays: vec![named("right_profiles")],
            correlate_where: expression("left.value = right.value"),
            match_policy: CorrelatorMatchPolicy::Latest,
            max_time: Duration::ZERO,
            timeout_policy,
            compiled_where_program: Some(where_program),
            compiled_output_programs: vec![None],
        };
    }

    #[nervix_primitives::test]
    async fn a_correlator_branch_resolves_sent_metrics_for_its_timeout_relays_beside_its_routes() {
        let node = OneProcessorBranch::new(|processor| {
            correlator_with_timeout_relays(
                processor,
                CorrelationTimeoutPolicy {
                    left: CorrelationTimeoutAction::SendTo {
                        relay: named("expired"),
                    },
                    right: CorrelationTimeoutAction::SendTo {
                        relay: named("unclaimed"),
                    },
                },
            );
        })
        .await;

        let outputs = node
            .branch
            .metrics
            .processor_outputs
            .get(&named::<ModelName>("node"))
            .assured("the branch resolves output metrics for its one processor");
        let mut relays = outputs.keys().map(RelayName::as_str).collect::<Vec<_>>();
        relays.sort_unstable();
        assert_eq!(relays, ["expired", "paired", "unclaimed"]);
    }

    #[nervix_primitives::test]
    async fn a_correlator_timeout_its_branch_cannot_deliver_fails_as_an_internal_error() {
        let value_schema = test_schema(&[("value", ParseAsType::I64)]);
        let mut node = OneProcessorBranch::new(|processor| {
            correlator_with_timeout_relays(
                processor,
                CorrelationTimeoutPolicy {
                    left: CorrelationTimeoutAction::SendTo {
                        relay: named("expired"),
                    },
                    right: CorrelationTimeoutAction::Drop,
                },
            );
        })
        .await;
        node.route_schemas(vec![("expired", value_schema)]);
        let (acks, completion) = AckSet::root();
        node.hand(value_batch(acks)).await;
        let snapshot = node
            .branch
            .domain_clock
            .snapshot()
            .assured("the test domain's clock is running");

        node.branch.tick(&snapshot).await;

        let expected = "correlator 'node' internal error in domain 'default': failed to forward \
                        the timeout message to relay 'expired'";
        assert_eq!(node.reported().await, expected);
        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck(expected.to_string())
        );
    }
}
