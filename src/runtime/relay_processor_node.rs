//! Execution of one processor in a branch and execution unit.
//!
//! Layer: data plane.
//! - **Owns.** Applying a prepared processor program to branch-local input and output.
//! - **Depends on.** Bound processor plans, Arrow and retained branch services.
//! - **Must not know.** Plexus parsing, semantic Models or cluster scheduling policy.

use error_stack::{Report, ResultExt as _};
use nervix_branches::{BranchLifetime, StateOpening, StateRemoval};
use nervix_models::DiscardedWorkKind;

use super::{state_change::branch::BranchStateChange, *};
use crate::runtime::window_state::WindowSnapshotError;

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
    #[error("could not read the domain routing")]
    DomainRouting,
    #[error("could not read the domain execution time")]
    ExecutionTime,
    #[error("the {} program is not prepared", .projection.clause())]
    MissingKeyProgram { projection: KeyProjectionKind },
    #[error("failed to build the {} input batch", .projection.clause())]
    KeyInput { projection: KeyProjectionKind },
    #[error("failed to evaluate the {} expressions", .projection.clause())]
    EvaluateKey { projection: KeyProjectionKind },
    #[error("failed to address the rows whose {} key failed", .projection.clause())]
    KeyFailureRows { projection: KeyProjectionKind },
    #[error("failed to build the deduplicated output batch")]
    DeduplicatedBatch,
    #[error("failed to build the batch of the rows the reorderer holds")]
    HeldBatch,
    #[error("failed to decode the input batch into messages")]
    DecodeInput,
    #[error("{buffers} output buffers do not match {routes} output routes")]
    OutputBufferCount { buffers: usize, routes: usize },
}

struct ProcessorInputExpressionContext<'a> {
    materialized_state: &'a HashMap<String, RuntimeValue>,
    execution_now: Timestamp,
}

/// The input a processor takes through its operation next.
enum ProcessorInput {
    /// A batch the processor was handed.
    Arrived(RelayRecordBatch),
    /// The message that waits first in the `REQUIRED WAIT` queue. It stays there, parked, until the
    /// read of its dependencies decided what becomes of it.
    Parked,
}

/// A row of a batch whose key part could not be computed, and the error it raised.
pub(in crate::runtime) struct FailedKeyRow {
    pub(in crate::runtime) row: usize,
    pub(in crate::runtime) error: RaisedMessageError,
}

/// The deduplicator or reorderer whose key failed for some rows of a batch, as it names itself on
/// their errors, and the relay state the key read.
struct KeyFailureContext<'a> {
    node_kind: ModelKind,
    processor: &'a ModelName,
    projection: KeyProjectionKind,
    materialized_state: &'a HashMap<String, RuntimeValue>,
    execution_now: Timestamp,
}

/// Refuses every row of `batch` whose key could not be computed, with the error it raised, before
/// the rest of the batch goes on. Each such row leaves the batch with its acknowledgements and is
/// offered to the node's own error arms, as a failing `FILTER WHERE` is; one no arm handles is
/// reported, counted and not acknowledged. Its message carries the row as `input` and the relay
/// state the key read.
///
/// Returns whether the rest of the batch goes on. A row that cannot be addressed fails the whole
/// batch as an internal error, before any acknowledgement left it.
async fn refuse_failed_keys(
    branch: &BranchRuntime,
    context: KeyFailureContext<'_>,
    batch: &mut RelayRecordBatch,
    failed: Vec<FailedKeyRow>,
) -> bool {
    if failed.is_empty() {
        return true;
    }
    let mut rows = Vec::with_capacity(failed.len());
    for failure in &failed {
        rows.push(failure.row);
    }
    let messages = match batch.take_messages(&rows) {
        Ok(messages) => messages,
        Err(error) => {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                context.node_kind,
                context.processor,
                batch.acks.iter(),
                &error.change_context(RelayProcessorError::KeyFailureRows {
                    projection: context.projection,
                }),
            );
            return false;
        }
    };
    let materialized_state = relay_state_snapshot_from_side_inputs(context.materialized_state);
    let mut errors = Vec::with_capacity(messages.len());
    for (failure, message) in failed.into_iter().zip(messages) {
        errors.push(planned_message_error(
            message,
            failure.error,
            None,
            materialized_state.clone(),
            context.execution_now,
        ));
    }
    branch
        .runtime
        .handle_planned_message_errors(
            branch.routing_snapshot.as_deref(),
            &branch.domain,
            NodeRef::new(context.node_kind, context.processor.clone()),
            Some(ErrorArmsSite::Node),
            errors,
        )
        .await;
    true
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
                    .unwrap_or_else(|| RuntimeInputCollector::new(policy, &self.held_buffers));
                collector.reconfigure(policy);
                (relay, collector)
            })
            .collect();

        self.from_where = template.from_where;
        self.compiled_from_where = template.compiled_from_where;
        self.filter_where = template.filter_where;
        self.compiled_filter_where = template.compiled_filter_where;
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
                for ack in &batch.acks {
                    ack.no_ack(reason.to_string());
                }
            }
        }
    }

    /// Releases as done every message this branch's processor holds, as the drop that destroys
    /// the processor does, and counts what it released by kind: collected input and output
    /// waiting in a route's buffer, `REQUIRED WAIT` messages, rows a reorderer holds, records a
    /// correlator holds and messages a WASM guest holds. A window's rows are state it confirmed as
    /// it took them in, so they go with the processor and release nothing.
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
            released.release_batch(DiscardedWorkKind::WaitingMessages, pending.unpark());
        }
        for route in &mut self.operation.output_routes_mut().routes {
            route.clear_flush_timer();
            for batch in std::mem::take(&mut route.pending) {
                released.release_batch(DiscardedWorkKind::UnprocessedMessages, batch);
            }
        }
        match &mut self.operation {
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
                for pending in state.release_all() {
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
            | RelayProcessorOperationNode::WindowProcessor { .. }
            | RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Inferencer { .. } => {}
        }
    }

    /// Begin the state of a branch the unit has just created for its key, as
    /// [`BranchLifetime::beginning`] decides: a deduplicator's keys, a window's rows, an
    /// inferencer's tensors, a reorderer's held rows or a correlator's waiting records that another
    /// lifetime of the key published are withdrawn, a higher number included, and the branch keeps
    /// what its own lifetime published. A unit restored from a list of branches older than the
    /// key's present branch creates that branch again, and the branch continues from the state it
    /// saved.
    pub(super) fn begin_branch_state(
        &mut self,
        executor: &Executor,
    ) -> error_stack::Result<(), WindowSnapshotError> {
        match &mut self.operation {
            RelayProcessorOperationNode::Deduplicator { keyspace, .. } => {
                keyspace.begin_with_branch();
            }
            RelayProcessorOperationNode::WindowProcessor {
                plan,
                state,
                replicated_state,
                continued_from,
                ..
            } => {
                let lifetime = BranchLifetime::new(Some(state.incarnation));
                let published = replicated_state.published_lifetime(executor)?;
                if let StateOpening::Withdraw = lifetime.beginning(published) {
                    *state = WindowProcessorState::new(plan, state.incarnation);
                    *continued_from = None;
                    replicated_state.generations.mark_live_dirty();
                }
            }
            RelayProcessorOperationNode::Inferencer { session, .. } => {
                if let Some(carried) = session.carried() {
                    carried.begin();
                }
            }
            RelayProcessorOperationNode::Reorderer { held_copy, .. } => held_copy.begin(),
            RelayProcessorOperationNode::Correlator { publisher, .. } => publisher.begin(),
            RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::WasmProcessor { .. } => {}
        }
        Ok(())
    }

    /// End the window of a branch the partition removed: drop its rows and, as
    /// [`BranchLifetime::removal`] decides, withdraw the window the key published, so the branch's
    /// last copy is empty. A window a later lifetime of the key published lives on with that
    /// lifetime, and nothing of this branch is published over it.
    ///
    /// A published lifetime that cannot be read leaves the window withdrawn, as a removal did
    /// before branch lifetimes were compared, and is returned for the caller to report.
    ///
    /// The rows that rested in the window go with it: [`Self::resting_window_rows`] says how many.
    pub(super) fn remove_window_state(
        &mut self,
        executor: &Executor,
    ) -> error_stack::Result<(), WindowSnapshotError> {
        let RelayProcessorOperationNode::WindowProcessor {
            plan,
            state,
            replicated_state,
            continued_from,
            ..
        } = &mut self.operation
        else {
            return Ok(());
        };
        *state = WindowProcessorState::new(plan, state.incarnation);
        *continued_from = None;
        let lifetime = BranchLifetime::new(Some(state.incarnation));
        let published = match replicated_state.published_lifetime(executor) {
            Ok(published) => published,
            Err(error) => {
                replicated_state.generations.mark_live_dirty();
                return Err(error);
            }
        };
        match lifetime.removal(published) {
            StateRemoval::Withdraw => replicated_state.generations.mark_live_dirty(),
            StateRemoval::Leave => replicated_state.generations.discard_live_changes(),
        }
        Ok(())
    }

    /// How many rows rest in this window, or none for a processor of another kind.
    pub(super) fn resting_window_rows(&self) -> usize {
        match &self.operation {
            RelayProcessorOperationNode::WindowProcessor { state, .. } => state.entries.len(),
            _ => 0,
        }
    }

    /// When this window continued from a running copy as its branch was built, the domain time the
    /// copy was published at, taken once.
    pub(super) fn take_window_recovery(&mut self) -> Option<Timestamp> {
        let RelayProcessorOperationNode::WindowProcessor { continued_from, .. } =
            &mut self.operation
        else {
            return None;
        };
        continued_from.take()
    }

    /// End the deduplicator of a branch the partition removed: drop its keys, and publish that none
    /// is left, before the branch's last checkpoint is written.
    pub(super) fn evict_deduplicator_state(&mut self) {
        if let RelayProcessorOperationNode::Deduplicator { keyspace, .. } = &mut self.operation {
            keyspace.remove_with_branch();
        }
    }

    pub(super) fn evict_inferencer_state(&mut self) {
        if let RelayProcessorOperationNode::Inferencer { session, .. } = &self.operation
            && let Some(carried) = session.carried()
        {
            carried.evict();
        }
    }

    /// End the held rows of a branch the partition removed: publish that none is left, before the
    /// branch's last checkpoint is written, and nothing the branch still holds after that.
    pub(super) fn evict_reorderer_state(&mut self) {
        if let RelayProcessorOperationNode::Reorderer { held_copy, .. } = &mut self.operation {
            held_copy.evict();
        }
    }

    /// End the waiting records of a correlator branch the partition removed, as
    /// [`Self::evict_reorderer_state`] ends a reorderer's rows, so a key that returns never finds
    /// the records of the branch it replaces.
    pub(super) fn evict_correlator_state(&mut self) {
        if let RelayProcessorOperationNode::Correlator { publisher, .. } = &mut self.operation {
            publisher.end();
        }
    }

    /// The branch's unit is not frozen for a planned move, so a reorderer's or a correlator's
    /// branch that handed over what it holds for one keeps it and publishes it again.
    pub(super) fn take_back_held_rows(&mut self) {
        match &mut self.operation {
            RelayProcessorOperationNode::Reorderer { held_copy, .. } => held_copy.take_back(),
            RelayProcessorOperationNode::Correlator { publisher, .. } => publisher.take_back(),
            RelayProcessorOperationNode::Deduplicator { .. }
            | RelayProcessorOperationNode::WindowProcessor { .. }
            | RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Inferencer { .. }
            | RelayProcessorOperationNode::WasmProcessor { .. } => {}
        }
    }

    /// Withdraw the replication route of an inferencer's, a reorderer's or a correlator's branch
    /// the partition removed, once its last checkpoint is written.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "retirement follows the exact branch task and its final checkpoint ending"
        )
    )]
    pub(super) fn retire_evicted_state(&self, runtime: &Runtime) {
        let routes = &runtime.inner.state_replication_routing;
        match &self.operation {
            RelayProcessorOperationNode::Inferencer { session, .. } => {
                if let Some(carried) = session.carried() {
                    routes.retire_inferencer(carried.publication());
                }
            }
            RelayProcessorOperationNode::Reorderer { held_copy, .. } => {
                routes.retire_reorderer(held_copy.publication());
            }
            RelayProcessorOperationNode::Correlator { publisher, .. } => {
                routes.retire_correlator(publisher.publication());
            }
            RelayProcessorOperationNode::Deduplicator { .. }
            | RelayProcessorOperationNode::WindowProcessor { .. }
            | RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::WasmProcessor { .. } => {}
        }
    }

    /// Whether this processor may pass on the rows it holds. Only a reorderer's branch that
    /// continued with the rows of a copy may not, and a correlator's that continued with waiting
    /// records, until its partition is known to list the branch.
    pub(super) fn may_release_held_rows(&self) -> bool {
        match &self.operation {
            RelayProcessorOperationNode::Reorderer { held_copy, .. } => held_copy.may_release(),
            RelayProcessorOperationNode::Correlator { publisher, .. } => publisher.may_release(),
            RelayProcessorOperationNode::Deduplicator { .. }
            | RelayProcessorOperationNode::WindowProcessor { .. }
            | RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Inferencer { .. }
            | RelayProcessorOperationNode::WasmProcessor { .. } => true,
        }
    }

    /// Whether this processor, in a unit on `course`, leaves the results that fall due in it to
    /// whoever goes on from the unit's state.
    ///
    /// A window keeps its rows and their deadlines in its state. Whoever goes on from the state sends
    /// what is due, so a window that ends or rests sends nothing itself: sent by both, the result
    /// would arrive twice, and sent into relays that end too, never.
    ///
    /// A guest keeps its totals and pending host-scheduled timeouts (`nervix_timeout_after_nanos`)
    /// in its saved state envelope. During a handoff (`UnitCourse::HandedOver`), due timeouts stay
    /// in the saved state so the next unit restores and fires them once on the domain clock. While
    /// its domain rests, a guest is still called at its timeouts as long as a source waits for an
    /// input it has not decided, because the domain's drain waits for it too.
    ///
    /// No state of a reorderer or a correlator carries the rows it holds on together with what their
    /// sources still wait for, so only the unit that holds them can send them. The other kinds start
    /// nothing as time passes.
    pub(super) fn leaves_due_results(&self, course: UnitCourse) -> bool {
        match &self.operation {
            RelayProcessorOperationNode::WindowProcessor { .. } => match course {
                UnitCourse::RunsOn | UnitCourse::Ends | UnitCourse::Dropped => false,
                UnitCourse::Rests | UnitCourse::Replaced | UnitCourse::HandedOver => true,
            },
            RelayProcessorOperationNode::WasmProcessor { ack_map, .. } => match course {
                UnitCourse::RunsOn
                | UnitCourse::Ends
                | UnitCourse::Replaced
                | UnitCourse::Dropped => false,
                UnitCourse::Rests => !ack_map.owe_an_answer(),
                UnitCourse::HandedOver => true,
            },
            RelayProcessorOperationNode::Reorderer { .. }
            | RelayProcessorOperationNode::Correlator { .. }
            | RelayProcessorOperationNode::Deduplicator { .. }
            | RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Inferencer { .. } => false,
        }
    }

    /// The signal that lets this processor pass on the rows it holds, while it waits for it.
    pub(super) fn awaited_listing(&self) -> Option<super::branch_listing::BranchListing> {
        match &self.operation {
            RelayProcessorOperationNode::Reorderer { held_copy, .. } => held_copy.awaited_listing(),
            RelayProcessorOperationNode::Correlator { publisher, .. } => {
                publisher.awaited_listing()
            }
            RelayProcessorOperationNode::Deduplicator { .. }
            | RelayProcessorOperationNode::WindowProcessor { .. }
            | RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Inferencer { .. }
            | RelayProcessorOperationNode::WasmProcessor { .. } => None,
        }
    }

    /// The branch's partition lists the branch: this processor may pass on the rows it holds.
    pub(super) fn open_held_rows(&mut self) {
        match &mut self.operation {
            RelayProcessorOperationNode::Reorderer { held_copy, .. } => held_copy.listed(),
            RelayProcessorOperationNode::Correlator { publisher, .. } => publisher.listed(),
            RelayProcessorOperationNode::Deduplicator { .. }
            | RelayProcessorOperationNode::WindowProcessor { .. }
            | RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Inferencer { .. }
            | RelayProcessorOperationNode::WasmProcessor { .. } => {}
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
                batch.acks.iter(),
                &Report::new(RelayProcessorError::MissingInputFilter { filter: kind }),
            );
            return None;
        };
        let plan = match plan_filter_map_messages(
            ProgramRun {
                executor: &branch.executor,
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
                Some(ErrorArmsSite::Node),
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
        self.execute_input(branch, incoming_relay, ProcessorInput::Arrived(batch))
    }

    /// Re-evaluates every message parked on `REQUIRED WAIT` against the state present now.
    ///
    /// A message keeps its place in the queue, and its park, while its dependencies are read, and
    /// leaves only once they decided what becomes of it. A read can wait for the node that holds
    /// the state, and the drop that destroys the processor throws the retry away wherever it waits:
    /// the message it read for is then still queued, so the drop releases it as done and counts it
    /// with the rest. Unparking the message for the read would also report its acknowledgement as
    /// active work for as long as the read takes, on this node and, through its root's progress, at
    /// the node that admitted it, and a drain that observed that work would request another flush
    /// generation, which re-evaluates the message once more.
    pub(super) async fn retry_parked(&mut self, branch: &mut BranchRuntime) {
        let parked = self.pending_materialized.len();
        for _ in 0..parked {
            nervix_primitives::task::consume_budget().await;
            let Some(waiting) = self.pending_materialized.front() else {
                break;
            };
            let input_relay = waiting.input_relay.clone();
            self.execute_input(branch, &input_relay, ProcessorInput::Parked)
                .await;
        }
    }

    /// Takes up the plan the domain routes by now, and returns the domain time the next input is
    /// evaluated at.
    fn begin_input(
        &mut self,
        branch: &BranchRuntime,
    ) -> error_stack::Result<Timestamp, RelayProcessorError> {
        let routing = branch
            .domain_routing()
            .change_context(RelayProcessorError::DomainRouting)?;
        self.refresh(routing);
        let snapshot = branch
            .domain_clock
            .snapshot()
            .change_context(RelayProcessorError::ExecutionTime)?;
        Ok(snapshot.now())
    }

    /// The branch whose state `input` depends on.
    fn input_key<'a>(&'a self, input: &'a ProcessorInput) -> &'a Option<BranchKey> {
        match input {
            ProcessorInput::Arrived(batch) => &batch.key,
            ProcessorInput::Parked => self
                .pending_materialized
                .front()
                .verified("a retry takes up a message it found in the queue")
                .branch_key(),
        }
    }

    /// Takes the batch of `input`, whose dependencies decided what becomes of it. A parked message
    /// leaves the queue and its park here, before anything acknowledges, fails or forwards it.
    fn take_input(&mut self, input: ProcessorInput) -> RelayRecordBatch {
        match input {
            ProcessorInput::Arrived(batch) => batch,
            ProcessorInput::Parked => self
                .pending_materialized
                .pop_front()
                .verified("the read borrowed this processor, so the message it read for is first")
                .unpark(),
        }
    }

    /// Leaves `input` waiting for a `REQUIRED WAIT` dependency that is absent. A batch that arrived
    /// parks behind the messages that wait already. A parked message never left its park, and goes
    /// behind the others, which the same retry takes up next.
    fn wait_for_dependency(
        &mut self,
        branch: &BranchRuntime,
        incoming_relay: &RelayName,
        input: ProcessorInput,
    ) {
        match input {
            ProcessorInput::Arrived(batch) => {
                self.pending_materialized
                    .push_back(PendingMaterializedBatch::new(incoming_relay.clone(), batch));
                branch
                    .runtime
                    .inner
                    .fault_injection
                    .record_materialized_wait_if_armed(&branch.domain, self.kind, &self.processor);
            }
            ProcessorInput::Parked => self.pending_materialized.rotate_left(1),
        }
    }

    /// Fails `input`, whose dependencies could not be read because of `error`, and reports it.
    fn refuse_input<C: error_stack::Context>(
        &mut self,
        branch: &BranchRuntime,
        input: ProcessorInput,
        error: &Report<C>,
    ) {
        let batch = self.take_input(input);
        branch.runtime.handle_internal_processor_error_for_acks(
            &branch.domain,
            self.kind,
            &self.processor,
            batch.acks.iter(),
            error,
        );
    }

    /// Takes `input` through this processor's operation once its dependencies are present, parks it
    /// while a `REQUIRED WAIT` dependency is absent, and answers it here when they end it.
    fn execute_input<'a>(
        &'a mut self,
        branch: &'a mut BranchRuntime,
        incoming_relay: &'a RelayName,
        input: ProcessorInput,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let execution_now = match self.begin_input(branch) {
                Ok(execution_now) => execution_now,
                Err(error) => {
                    self.refuse_input(branch, input, &error);
                    return;
                }
            };
            let resolution = self
                .resolve_materialized_dependencies(branch, self.input_key(&input), execution_now)
                .await;
            let materialized_values = match resolution {
                Ok(MaterializedDependencyResolution::Ready(values)) => values,
                Ok(MaterializedDependencyResolution::Skip) => {
                    self.take_input(input).ack_success();
                    return;
                }
                Ok(MaterializedDependencyResolution::Wait) => {
                    self.wait_for_dependency(branch, incoming_relay, input);
                    return;
                }
                Err(error) => {
                    self.refuse_input(branch, input, &error);
                    return;
                }
            };
            let batch = self.take_input(input);
            // The branch counts the batch until this step is over. The step can answer the rows
            // before it hands on what it made of them, as a window does.
            let _in_motion = batch.acks.work().cloned();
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
            // Each operation that awaits several steps runs them in an async block of its own. The
            // block is part of this future, so nothing more is allocated, and a debug build's frame
            // for this function holds one future for that operation rather than a temporary for
            // every future each operation awaits, which together outgrow a test thread's stack.
            match &mut self.operation {
                RelayProcessorOperationNode::Deduplicator {
                    output_routes,
                    deduplicate_on: _,
                    max_time,
                    compiled_key_program,
                    keyspace,
                } => {
                    async {
                        let key_input_batch = batch.batch.clone();
                        let key_input_keys = batch.keys.clone();
                        let Some(key_program) = compiled_key_program.as_ref() else {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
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
                                    &branch.executor,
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
                                    batch.acks.iter(),
                                    &error.change_context(RelayProcessorError::EvaluateKey {
                                        projection: KeyProjectionKind::Deduplicator,
                                    }),
                                );
                                return;
                            }
                        };

                        let mut batch = batch;
                        let row_count = batch.acks.len();
                        let mut keys = Vec::with_capacity(row_count);
                        let mut failed = Vec::new();
                        for row in 0..row_count {
                            trace!(
                                processor = self.processor.as_str(),
                                operator = "deduplicator",
                                "parametrized relay operator received message"
                            );
                            match super::reorderer::row_key_with(
                                &key_result.batch,
                                key_program.key_column_offset,
                                key_program.key_count,
                                row,
                                super::processor_key_columns::named_key_part,
                            ) {
                                RowKey::Parts(parts) => {
                                    keys.push(AdmittedKey::Computed(DeduplicatorKey::new(parts)));
                                }
                                RowKey::Failed(side_error) => {
                                    keys.push(AdmittedKey::Failed);
                                    failed.push(FailedKeyRow {
                                        row,
                                        error: key_program
                                            .part_errors
                                            .raise(side_error, execution_now),
                                    });
                                }
                            }
                        }
                        let refused = refuse_failed_keys(
                            branch,
                            KeyFailureContext {
                                node_kind: self.kind,
                                processor: &self.processor,
                                projection: KeyProjectionKind::Deduplicator,
                                materialized_state: &materialized_values,
                                execution_now,
                            },
                            &mut batch,
                            failed,
                        )
                        .await;
                        if !refused {
                            return;
                        }

                        let admission = keyspace.admit(keys, execution_now, *max_time);
                        let mut forwarded_rows = Vec::new();
                        for (row, (admitted, acks)) in
                            admission.rows.iter().zip(batch.acks.iter()).enumerate()
                        {
                            match admitted {
                                RowAdmission::Forward => forwarded_rows.push(row),
                                RowAdmission::Repeat => {
                                    debug!(
                                        deduplicator = self.processor.as_str(),
                                        "parametrized deduplicator dropped duplicate message"
                                    );
                                    acks.ack_success();
                                }
                                RowAdmission::Failed => {}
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
                            keyspace.remove_reserved_keys(&admission.reserved);
                            return;
                        };

                        for ack in dispatched_acks {
                            ack.ack_success();
                        }
                    }
                    .await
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
                    result_roots,
                    ..
                } => {
                    async {
                        let messages = match batch.try_into_messages() {
                            Ok(messages) => messages,
                            Err(error_and_batch) => {
                                let failure = *error_and_batch;
                                let batch = failure.preserved;
                                branch.runtime.handle_internal_processor_error_for_acks(
                                    &branch.domain,
                                    self.kind,
                                    &self.processor,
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
                        // Every route's aggregate arguments are evaluated over the whole batch
                        // once.
                        let evaluated = self
                            .remote_ack_timing
                            .keep_alive_while_pending(
                                messages.as_slice(),
                                evaluate_window_arguments(
                                    &branch.executor,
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
                                                Some(ErrorArmsSite::Node),
                                                MessageErrorClass::EVALUATION,
                                                format!(
                                                    "window processor '{}' aggregate input \
                                                     failed: {failure:#}",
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
                                        Some(ErrorArmsSite::Node),
                                        MessageErrorClass::EVALUATION,
                                        format!(
                                            "window processor '{}' aggregate input failed: \
                                             {refusal:#}",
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
                                                Some(ErrorArmsSite::Node),
                                                MessageErrorClass::LIMIT,
                                                format!(
                                                    "window processor '{}' cannot admit row: \
                                                     {error:#}",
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
                                    branch,
                                    output_routes,
                                    materialized_state: &self.materialized_state,
                                    result_roots,
                                    closing: WindowClosing::ByInput,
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
                    .await
                }
                RelayProcessorOperationNode::Reorderer {
                    output_routes,
                    order_by: _,
                    max_time: _,
                    compiled_program,
                    output_buffers,
                    arrival_sequence,
                    held_copy,
                } => {
                    async {
                        // A record reaches a branch only through the list that names the branch.
                        held_copy.listed();
                        let Some(program) = compiled_program.as_ref() else {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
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
                                        &branch.executor,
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
                                batch.acks.iter(),
                                &Report::new(RelayProcessorError::OutputBufferCount {
                                    buffers: output_buffers.len(),
                                    routes: output_routes.routes.len(),
                                }),
                            );
                            return;
                        }
                        let mut batch = batch;
                        let row_count = batch.batch.batch().num_rows();
                        let mut row_ordering = Vec::with_capacity(row_count);
                        let mut held_rows = Vec::with_capacity(row_count);
                        let mut failed = Vec::new();
                        for row in 0..row_count {
                            let key = match super::reorderer::row_key_with(
                                &key_result.batch,
                                program.key_column_offset,
                                program.key_count,
                                row,
                                super::processor_key_columns::named_key_part,
                            ) {
                                RowKey::Parts(parts) => parts,
                                RowKey::Failed(side_error) => {
                                    failed.push(FailedKeyRow {
                                        row,
                                        error: program.part_errors.raise(side_error, execution_now),
                                    });
                                    continue;
                                }
                            };
                            let sequence = *arrival_sequence;
                            *arrival_sequence = arrival_sequence
                                .checked_add(1)
                                .assured("a reorderer cannot admit 2^64 rows in one branch");
                            row_ordering.push(ReordererRowOrder {
                                key,
                                arrival_sequence: sequence,
                            });
                            held_rows.push(row);
                        }
                        if !failed.is_empty() {
                            let refused = refuse_failed_keys(
                                branch,
                                KeyFailureContext {
                                    node_kind: self.kind,
                                    processor: &self.processor,
                                    projection: KeyProjectionKind::Reorderer,
                                    materialized_state: &materialized_values,
                                    execution_now,
                                },
                                &mut batch,
                                failed,
                            )
                            .await;
                            if !refused || held_rows.is_empty() {
                                return;
                            }
                            // The rows the reorderer holds are the batch without the refused ones,
                            // in the order of their keys above.
                            batch = match batch.take(&held_rows) {
                                Ok(held) => held,
                                Err(failure) => {
                                    branch.runtime.handle_internal_processor_error_for_acks(
                                        &branch.domain,
                                        self.kind,
                                        &self.processor,
                                        failure.preserved.iter(),
                                        &failure
                                            .error
                                            .change_context(RelayProcessorError::HeldBatch),
                                    );
                                    return;
                                }
                            };
                        }
                        batch.claim_once(&crate::runtime_schema::HeldArrowPool::of(
                            &branch.executor,
                        ));
                        let held = super::state_memory::line(&branch.executor);
                        let row_ordering =
                            Arc::new(ReordererOrdering::new(row_ordering, Some(&held)));
                        let domain_clock = branch.domain_clock.clone();
                        let flush_snapshot = match domain_clock.snapshot() {
                            Ok(snapshot) => snapshot,
                            Err(error) => {
                                branch.runtime.handle_internal_processor_error_for_acks(
                                    &branch.domain,
                                    self.kind,
                                    &self.processor,
                                    batch.acks.iter(),
                                    &error.change_context(RouteOutputError::BufferClock),
                                );
                                return;
                            }
                        };
                        held_copy.mark_changed();
                        let route_batches = batch.into_attached_fanout(output_routes.routes.len());
                        let mut due_outputs = Vec::new();
                        for (output_index, route_batch) in route_batches.into_iter().enumerate() {
                            let output_buffer = &mut output_buffers[output_index];
                            output_buffer.push(
                                route_batch,
                                Arc::clone(&row_ordering),
                                execution_now,
                            );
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
                                        output_buffer.acks(),
                                        &error.change_context(
                                            RouteOutputError::StartFlushDeadline {
                                                relay: output.relay.clone(),
                                            },
                                        ),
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
                    .await
                }
                RelayProcessorOperationNode::Correlator {
                    output_routes,
                    left_relays,
                    right_relays,
                    correlate_by: _,
                    match_policy,
                    max_time: _,
                    timeout_policy: _,
                    compiled_key_programs,
                    compiled_output_programs,
                    state,
                    publisher,
                } => {
                    async {
                        // A record reaches a branch only through the list that names the branch.
                        publisher.listed();
                        let side = if left_relays.contains(incoming_relay) {
                            CorrelatorSide::Left
                        } else if right_relays.contains(incoming_relay) {
                            CorrelatorSide::Right
                        } else {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                batch.acks.iter(),
                                &Report::new(CorrelatorError::UnexpectedRelay {
                                    relay: incoming_relay.clone(),
                                }),
                            );
                            return;
                        };
                        let projection = KeyProjectionKind::Correlator(side);
                        let Some(key_programs) = compiled_key_programs.as_deref() else {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                batch.acks.iter(),
                                &Report::new(RelayProcessorError::MissingKeyProgram { projection }),
                            );
                            return;
                        };
                        // Every record's key is computed once, for the whole batch, before anything
                        // of the waiting state changes.
                        let arriving = self
                            .remote_ack_timing
                            .keep_alive_while_pending(
                                &batch,
                                self.remote_ack_timing.keep_alive_while_pending(
                                    &**state,
                                    correlator_arriving_keys(
                                        ProgramRun {
                                            executor: &branch.executor,
                                            now: execution_now,
                                            ack_timing: &self.remote_ack_timing,
                                        },
                                        key_programs.side(side),
                                        side,
                                        &batch,
                                        &materialized_values,
                                    ),
                                ),
                            )
                            .await;
                        let ArrivingKeys { keys, failed } = match arriving {
                            Ok(arriving) => arriving,
                            Err(error) => {
                                branch.runtime.handle_internal_processor_error_for_acks(
                                    &branch.domain,
                                    self.kind,
                                    &self.processor,
                                    batch.acks.iter(),
                                    &error,
                                );
                                return;
                            }
                        };
                        if keys.len() != batch.acks.len() {
                            branch.runtime.handle_internal_processor_error_for_acks(
                                &branch.domain,
                                self.kind,
                                &self.processor,
                                batch.acks.iter(),
                                &Report::new(CorrelatorError::ArrivingKeyCount {
                                    keys: keys.len(),
                                    rows: batch.acks.len(),
                                }),
                            );
                            return;
                        }
                        // A record without a key fails alone: it pairs with nothing, waits for
                        // nothing and changes no waiting record.
                        let mut batch = batch;
                        let refused = refuse_failed_keys(
                            branch,
                            KeyFailureContext {
                                node_kind: self.kind,
                                processor: &self.processor,
                                projection,
                                materialized_state: &materialized_values,
                                execution_now,
                            },
                            &mut batch,
                            failed,
                        )
                        .await;
                        if !refused {
                            return;
                        }
                        let messages = match batch.try_into_messages() {
                            Ok(messages) => messages,
                            Err(error_and_batch) => {
                                let failure = *error_and_batch;
                                let batch = failure.preserved;
                                branch.runtime.handle_internal_processor_error_for_acks(
                                    &branch.domain,
                                    self.kind,
                                    &self.processor,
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
                        let materialized_state = state.side_inputs(materialized_values);
                        // Every record with a key starts to wait or takes its partner away.
                        publisher.changed();
                        for (message, key) in messages.into_iter().zip(keys) {
                            nervix_primitives::task::consume_budget().await;
                            // A record whose key failed left the batch with its acknowledgement, as
                            // its error was reported above.
                            let Some(key) = key else {
                                continue;
                            };
                            let incoming = CorrelatorPendingMessage::arriving(
                                execution_now,
                                message,
                                materialized_state.clone(),
                            );
                            if let Some(pair) = state.correlate(side, *match_policy, key, incoming)
                            {
                                correlations.push(pair);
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
                                    correlations.iter().flat_map(|(left, right)| {
                                        [&left.message.acks, &right.message.acks]
                                    }),
                                    &error.change_context(CorrelatorError::MatchedBatch),
                                );
                                return;
                            }
                        };
                        // A pair's acknowledgement is the two records' own shares, which its routes
                        // resolve: nothing else holds them once the pair is made.
                        let mut pair_acks = correlations
                            .into_iter()
                            .map(|(left, right)| {
                                AckSet::merged([left.message.acks, right.message.acks])
                            })
                            .collect::<Vec<_>>();
                        for (output_index, output_program) in
                            output_programs.into_iter().enumerate()
                        {
                            nervix_primitives::task::consume_budget().await;
                            let route_acks = if output_index + 1 == output_count {
                                std::mem::take(&mut pair_acks)
                            } else {
                                pair_acks.iter().map(AckSet::attached).collect()
                            };
                            let outcomes = match self
                                .remote_ack_timing
                                .keep_alive_while_pending(
                                    &**state,
                                    evaluate_correlator_output_batch(
                                        ProgramRun {
                                            executor: &branch.executor,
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
                                    &**state,
                                    enqueue_correlator_output(
                                        CorrelatorOutputContext {
                                            branch,
                                            node_kind: self.kind,
                                            processor: &self.processor,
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
                    .await
                }
                RelayProcessorOperationNode::Junction { output_routes } => {
                    flush_branch_junction(
                        JunctionFlushContext {
                            branch,
                            node_kind: self.kind,
                            processor: &self.processor,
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
                    result_roots,
                    state_reset,
                    failed_timeout_revision,
                } => {
                    *failed_timeout_revision = None;
                    pending.push(batch);
                    flush_branch_wasm_processor(
                        WasmFlushContext {
                            branch,
                            node_kind: self.kind,
                            processor: &self.processor,
                            input_relays: &self.input_relays,
                            output_routes,
                            resource,
                            resource_version: *resource_version,
                            file,
                            limits: *limits,
                            rejected_state_policy: *rejected_state_policy,
                            replicated_state,
                            result_roots,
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

    /// Runs what is due: the output its collectors and routes hold, and the results that fall due in
    /// it, unless a unit on `course` leaves those.
    pub(super) fn tick<'a>(
        &'a mut self,
        branch: &'a mut BranchRuntime,
        course: UnitCourse,
        snapshot: &'a DomainExecutionSnapshot,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let now = snapshot.now();
            self.flush_due_collected_inputs(branch, snapshot).await;
            // Reorderer rows live in its ordering buffers, which share these routes' flush
            // timers. The generic output buffer has no rows to release and must not clear a
            // reorderer's timer before the ordering buffer inspects it below.
            if !matches!(
                &self.operation,
                RelayProcessorOperationNode::Reorderer { .. }
            ) {
                flush_due_processor_outputs(
                    ProcessorOutputDispatchContext {
                        branch,
                        node_kind: self.kind,
                        entity_kind: self.kind,
                        processor: &self.processor,
                        materialized_state: ProcessorMaterializedState::ResolvedAtDispatch(
                            &self.materialized_state,
                        ),
                        execution_now: now,
                    },
                    self.operation.output_routes_mut(),
                    now,
                )
                .await;
            }
            if self.leaves_due_results(course) {
                return;
            }
            if matches!(
                self.operation,
                RelayProcessorOperationNode::WasmProcessor { .. }
            ) && !self.ensure_wasm_instance_for_due_timeout(branch, now).await
            {
                return;
            }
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
                    result_roots,
                    ..
                } => {
                    let changed = flush_ready_window_processor(
                        WindowFlushContext {
                            node_kind: self.kind,
                            processor: &self.processor,
                            branch,
                            output_routes,
                            materialized_state: &self.materialized_state,
                            result_roots,
                            closing: WindowClosing::ByTime,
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
                    held_copy,
                    ..
                } => {
                    if !held_copy.may_release() {
                        return;
                    }
                    let mut due_outputs = Vec::new();
                    for (output_index, output_buffer) in output_buffers.iter_mut().enumerate() {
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
                                let acks = output_buffer.acks().cloned().collect::<Vec<_>>();
                                held_copy.mark_changed();
                                output_buffer.clear();
                                output_routes.routes[output_index].clear_flush_timer();
                                branch.runtime.handle_internal_processor_error_for_acks(
                                    &branch.domain,
                                    self.kind,
                                    &self.processor,
                                    acks.iter(),
                                    &error.change_context(RouteOutputError::InspectFlushDeadline {
                                        relay: output_routes.routes[output_index].relay.clone(),
                                    }),
                                );
                                continue;
                            }
                        };
                        if max_time_due || flush_due {
                            due_outputs.push(output_index);
                        }
                    }
                    for output_index in due_outputs {
                        held_copy.mark_changed();
                        flush_branch_reorderer_output(
                            ReordererFlushContext {
                                branch,
                                node_kind: self.kind,
                                processor: &self.processor,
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
                    publisher,
                    ..
                } => {
                    if !publisher.may_release() {
                        return;
                    }
                    let timed_out = state
                        .take_timed_out(*max_time, now)
                        .into_iter()
                        .map(|(side, message)| match side {
                            CorrelatorSide::Left => (timeout_policy.left.clone(), message),
                            CorrelatorSide::Right => (timeout_policy.right.clone(), message),
                        })
                        .collect::<Vec<_>>();
                    if !timed_out.is_empty() {
                        publisher.changed();
                    }
                    for (action, message) in timed_out {
                        handle_correlator_timeout_action(
                            CorrelatorTimeoutContext {
                                branch,
                                node_kind: self.kind,
                                processor: &self.processor,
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
                    result_roots,
                    state_reset,
                    ..
                } => {
                    if !matches!(state_reset, WasmGuestStateResetFence::Open) {
                        return;
                    }
                    if wasm_instance_next_deadline(instance.as_deref())
                        .is_none_or(|deadline| deadline > now)
                    {
                        return;
                    }
                    // The branch counts what its guest is about to emit before the guest runs.
                    let _making = match result_roots.begin(WorkOrigin::Generated) {
                        OwnOutput::Begun(making) => making,
                        // The branch is ending, so its guest makes nothing new. Only the guest can
                        // decide an input it still holds, so until then its timeouts go on.
                        OwnOutput::Refused if ack_map.is_empty() => return,
                        OwnOutput::Refused => None,
                    };
                    let Some(live) = instance.as_mut() else {
                        return;
                    };
                    let due_timeouts = live.guest.take_due_timeout_requests(now);
                    if due_timeouts.is_empty() {
                        return;
                    }
                    if output_routes.routes.is_empty() {
                        for (_, context) in ack_map.drain() {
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
                    // Every timeout callback is completed on its own, so a later callback that ends
                    // the instance never takes the decisions of an earlier one, or the state it
                    // left, down with it.
                    for timeout in due_timeouts {
                        nervix_primitives::task::consume_budget().await;
                        let Some(live) = instance.as_mut() else {
                            // A callback before this one ended the instance, and the timeouts it
                            // had requested ended with it.
                            break;
                        };
                        live.runs_a_timeout();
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
                        WasmCallbackCompletion {
                            branch: &mut *branch,
                            node_kind: self.kind,
                            processor: &self.processor,
                            output_routes: &mut *output_routes,
                            input_schema: &schemas.input,
                            output_schemas: &schemas.outputs,
                            replicated_state,
                            callback: WasmCallbackOutput::Timeout,
                            result_roots,
                            origin: WorkOrigin::Generated,
                            execution_now: now,
                        }
                        .complete(timeout_result, instance, ack_map)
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
            let materialized_state = &self.materialized_state;
            flush_all_processor_outputs(
                ProcessorOutputDispatchContext {
                    branch,
                    node_kind,
                    entity_kind: node_kind,
                    processor,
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

    /// Releases every row a reorderer holds, each route's rows in the order of the key that
    /// admitted them, because that key ends with this branch's unit. A branch that may not pass on
    /// its rows yet keeps them. Other kinds hold no rows for a key of their own.
    pub(super) fn release_held_rows<'a>(
        &'a mut self,
        branch: &'a mut BranchRuntime,
        execution_now: Timestamp,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let RelayProcessorOperationNode::Reorderer {
                output_routes,
                output_buffers,
                held_copy,
                ..
            } = &mut self.operation
            else {
                return;
            };
            if !held_copy.may_release() {
                return;
            }
            for (output_index, output_buffer) in output_buffers.iter_mut().enumerate() {
                nervix_primitives::task::consume_budget().await;
                if output_buffer.is_empty() {
                    continue;
                }
                held_copy.mark_changed();
                flush_branch_reorderer_output(
                    ReordererFlushContext {
                        branch,
                        node_kind: self.kind,
                        processor: &self.processor,
                        output_routes,
                        materialized_state: &self.materialized_state,
                        execution_now,
                    },
                    output_buffer,
                    output_index,
                )
                .await;
            }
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
                result_roots,
                state_reset,
                ..
            } = &mut self.operation
            else {
                return;
            };
            let Some(live) = instance.as_mut() else {
                return;
            };
            // Asked from here on, also where the flush ends before it reaches the guest: asking it
            // again would end the same way, and a planned move would ask for ever.
            live.is_asked_to_flush();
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
            // A flush that emits nothing and leaves scheduled timeouts unchanged decides no input,
            // so no acknowledgement waits for a save of it. Draining asks every branch to flush
            // again and again, and saving after each empty flush would copy and write the unchanged
            // state of every idle branch for nothing.
            if let Ok(outputs) = &flush_result
                && outputs.is_empty()
                && !live.guest.timeouts_changed_since_save()
            {
                return;
            }
            WasmCallbackCompletion {
                branch,
                node_kind: self.kind,
                processor: &self.processor,
                output_routes,
                input_schema: &schemas.input,
                output_schemas: &schemas.outputs,
                replicated_state,
                callback: WasmCallbackOutput::QuiesceFlush,
                result_roots,
                // The host asked, and what the guest answers with it buffered of the input it
                // took.
                origin: WorkOrigin::Accepted,
                execution_now,
            }
            .complete(flush_result, instance, ack_map)
            .await;
        })
    }

    /// Publish the live state this branch task owns for everything outside the task to read,
    /// while the branch keeps running.
    pub(super) fn snapshot_live_state(
        &mut self,
        branch: &mut BranchRuntime,
    ) -> error_stack::Result<(), ProcessorLiveStateError> {
        self.publish_live_state(branch, LiveStatePublication::Running)
    }

    /// Publish the live state this branch task owns as the last state before the branch stops,
    /// so a window's copy says it confirmed nothing after it, and a reorderer's or a correlator's
    /// that it holds nothing: what it still holds is cut as the branch ends. After an enforced stop
    /// both keep the copy they published last, whose rows continue once the domain starts.
    pub(super) fn publish_final_live_state(
        &mut self,
        branch: &mut BranchRuntime,
    ) -> error_stack::Result<(), ProcessorLiveStateError> {
        self.publish_live_state(branch, LiveStatePublication::Final)
    }

    fn publish_live_state(
        &mut self,
        branch: &mut BranchRuntime,
        publication: LiveStatePublication,
    ) -> error_stack::Result<(), ProcessorLiveStateError> {
        match &mut self.operation {
            RelayProcessorOperationNode::Deduplicator { keyspace, .. } => {
                keyspace.publish();
                Ok(())
            }
            RelayProcessorOperationNode::WindowProcessor {
                state,
                replicated_state,
                ..
            } => {
                let changed = replicated_state.generations.is_live_dirty();
                let publication = match publication {
                    LiveStatePublication::Final => WindowPublication::Final,
                    LiveStatePublication::Running => {
                        if !changed {
                            return Ok(());
                        }
                        let now = match branch.domain_clock.snapshot() {
                            Ok(snapshot) => snapshot.now(),
                            Err(error) => {
                                let error =
                                    error.change_context(WindowProcessorError::PublicationTime {
                                        processor: self.processor.clone(),
                                    });
                                return Err(report_window_publication_failure(
                                    branch,
                                    self.kind,
                                    &self.processor,
                                    error,
                                ));
                            }
                        };
                        WindowPublication::Running { now }
                    }
                };
                if !publication.is_due(state.last_copy, changed) {
                    return Ok(());
                }
                // The window confirmed its rows as it took them in, so a publication that fails
                // keeps every row: the failure is reported, the window stays changed, and the next
                // publication tries again.
                if let Err(error) = publish_window_processor_live_state(
                    &self.processor,
                    replicated_state,
                    state,
                    publication,
                ) {
                    replicated_state.generations.mark_live_dirty();
                    return Err(report_window_publication_failure(
                        branch,
                        self.kind,
                        &self.processor,
                        error,
                    ));
                }
                Ok(())
            }
            RelayProcessorOperationNode::Reorderer {
                output_routes,
                output_buffers,
                arrival_sequence,
                held_copy,
                ..
            } => {
                match publication {
                    LiveStatePublication::Final => {
                        let stop_enforced = nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a branch reads how its domain's stop ended as it publishes its last \
                             state",
                            branch.runtime.stop_was_enforced(&branch.domain)
                        );
                        if stop_enforced {
                            held_copy.leave();
                        } else {
                            held_copy.cut();
                        }
                    }
                    LiveStatePublication::Running => {
                        let taken_at = branch
                            .domain_clock
                            .snapshot()
                            .change_context_lazy(|| ProcessorLiveStateError {
                                branch: BranchScope::from(&branch.key),
                            })?
                            .now();
                        held_copy.publish(
                            *arrival_sequence,
                            &output_routes.routes,
                            output_buffers,
                            taken_at,
                        );
                    }
                }
                Ok(())
            }
            RelayProcessorOperationNode::Correlator {
                state, publisher, ..
            } => {
                match publication {
                    LiveStatePublication::Final => {
                        let stop_enforced = nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a branch reads how its domain's stop ended as it publishes its last \
                             state",
                            branch.runtime.stop_was_enforced(&branch.domain)
                        );
                        if stop_enforced {
                            publisher.leave();
                        } else {
                            publisher.end();
                        }
                    }
                    LiveStatePublication::Running => publisher.publish(state),
                }
                Ok(())
            }
            RelayProcessorOperationNode::Junction { .. }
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
                    carried.checkpoint();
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
                // A handoff moves the branch next, so its copy is final. A backup cut's branch
                // keeps running after it; the quiesced cut itself marks the copy it archives.
                let publication = match purpose {
                    ProcessorCheckpointPurpose::OwnershipHandoff => WindowPublication::Final,
                    ProcessorCheckpointPurpose::BackupCut => {
                        WindowPublication::Running { now: execution_now }
                    }
                };
                let changed = replicated_state.generations.is_live_dirty();
                if !publication.is_due(state.last_copy, changed) {
                    return Ok(());
                }
                publish_window_processor_live_state(
                    &self.processor,
                    replicated_state,
                    state,
                    publication,
                )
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
                    // The guest saved its state after its last callback that decided an input.
                    ProcessorCheckpointPurpose::BackupCut => Ok(()),
                    ProcessorCheckpointPurpose::OwnershipHandoff => {
                        save_wasm_guest_for_handoff(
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
            RelayProcessorOperationNode::Reorderer {
                output_buffers,
                held_copy,
                ..
            } => {
                match purpose {
                    // An archive leaves out the rows a reorderer holds.
                    ProcessorCheckpointPurpose::BackupCut => {}
                    ProcessorCheckpointPurpose::OwnershipHandoff => {
                        held_copy.hand_over(output_buffers);
                    }
                }
                Ok(())
            }
            RelayProcessorOperationNode::Correlator {
                state, publisher, ..
            } => {
                match purpose {
                    // An archive leaves out the records a correlator keeps waiting.
                    ProcessorCheckpointPurpose::BackupCut => {}
                    ProcessorCheckpointPurpose::OwnershipHandoff => publisher.hand_over(state),
                }
                Ok(())
            }
            RelayProcessorOperationNode::Junction { .. } => Ok(()),
        }
    }

    /// Applies a statement's change to the state this node keeps for its branch, between two of the
    /// branch's batches. `now` is the branch's time.
    ///
    /// A statement is refused before it reaches a branch whose state accepts no change, so a node
    /// that keeps no such state lets go of the change, which tells the statement that it changed
    /// nothing.
    pub(super) async fn change_state(&mut self, now: Timestamp, change: BranchStateChange) {
        match &mut self.operation {
            RelayProcessorOperationNode::Deduplicator {
                keyspace, max_time, ..
            } => change.apply_to_keys(keyspace, now, *max_time).await,
            RelayProcessorOperationNode::Inferencer { session, .. } => {
                if let Some(carried) = session.carried_mut() {
                    change.apply_to_inferencer(carried);
                } else {
                    drop(change);
                }
            }
            RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::WindowProcessor { .. }
            | RelayProcessorOperationNode::Reorderer { .. }
            | RelayProcessorOperationNode::Correlator { .. }
            | RelayProcessorOperationNode::WasmProcessor { .. } => drop(change),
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
            RelayProcessorOperationNode::WasmProcessor {
                replicated_state, ..
            } => {
                // The branch publishes its guest's state after every callback by itself, so the
                // task has nothing to ask it for.
                let task = runtime.spawn_published_branch_state_snapshot_task(
                    shutdown_tx,
                    PublishedBranchState::WasmProcessor(replicated_state.clone()),
                    None,
                    (),
                );
                return SpawnedSnapshotTask {
                    task,
                    requests: None,
                };
            }
            RelayProcessorOperationNode::Reorderer { held_copy, .. } => {
                PublishedBranchState::Reorderer(held_copy.publication().clone())
            }
            RelayProcessorOperationNode::Correlator { publisher, .. } => {
                PublishedBranchState::Correlator(publisher.publication().clone())
            }
            RelayProcessorOperationNode::Junction { .. } => {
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
                Some(request_tx),
                carried.metrics(),
            )
        } else {
            runtime.spawn_published_branch_state_snapshot_task(
                shutdown_tx,
                published,
                Some(request_tx),
                (),
            )
        };
        let requests = task.is_some().then_some(request_rx);
        SpawnedSnapshotTask { task, requests }
    }

    /// Has the branch count a result it can't send yet as work in motion: one that is due by `now`,
    /// or any that can fall due while the unit `waits`, at rest or in a move.
    pub(super) fn count_owed_results(&mut self, now: Timestamp, waits: bool) {
        let owes = self
            .next_deadline(UnitCourse::RunsOn)
            .is_some_and(|deadline| waits || deadline <= now);
        match &mut self.operation {
            RelayProcessorOperationNode::WindowProcessor {
                state,
                result_roots,
                ..
            } => result_roots.owe(owes.then(|| state.results_origin())),
            RelayProcessorOperationNode::WasmProcessor { result_roots, .. } => {
                result_roots.owe(owes.then_some(WorkOrigin::Generated));
            }
            RelayProcessorOperationNode::Deduplicator { .. }
            | RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Reorderer { .. }
            | RelayProcessorOperationNode::Correlator { .. }
            | RelayProcessorOperationNode::Inferencer { .. } => {}
        }
    }

    /// The next time this processor acts on its own, in a unit on `course`. A result it leaves is
    /// nothing it waits for.
    pub(super) fn next_deadline(&self, course: UnitCourse) -> Option<Timestamp> {
        if self.leaves_due_results(course) {
            return None;
        }
        match &self.operation {
            RelayProcessorOperationNode::Deduplicator { .. } => None,
            RelayProcessorOperationNode::WindowProcessor {
                width_duration,
                state,
                result_roots,
                ..
            } => {
                // A window of an ending branch closes no more, so its width is no deadline.
                let width_duration = width_duration.filter(|_| result_roots.may_begin());
                window_next_deadline(state, width_duration)
            }
            RelayProcessorOperationNode::Junction { .. } => None,
            RelayProcessorOperationNode::Reorderer {
                max_time,
                output_buffers,
                held_copy,
                ..
            } => {
                if !held_copy.may_release() {
                    return None;
                }
                output_buffers
                    .iter()
                    .filter_map(ReordererOutputBuffer::first_received_at)
                    .map(|received_at| checked_add_duration_to_timestamp(received_at, *max_time))
                    .min()
            }
            RelayProcessorOperationNode::Correlator {
                max_time,
                state,
                publisher,
                ..
            } => {
                if !publisher.may_release() {
                    return None;
                }
                state.next_timeout(*max_time)
            }
            RelayProcessorOperationNode::Inferencer { .. } => None,
            RelayProcessorOperationNode::WasmProcessor {
                instance,
                replicated_state,
                ack_map,
                result_roots,
                state_reset,
                failed_timeout_revision,
                ..
            } => {
                if !matches!(state_reset, WasmGuestStateResetFence::Open) {
                    return None;
                }
                // The guest of an ending branch runs at its timeouts only while it holds input.
                if ack_map.is_empty() && !result_roots.may_begin() {
                    return None;
                }
                match instance.as_deref() {
                    Some(live) => wasm_instance_next_deadline(Some(live)),
                    None => {
                        let held = replicated_state.held_revision();
                        if held.is_some() && *failed_timeout_revision == held {
                            None
                        } else {
                            replicated_state.next_timeout_deadline()
                        }
                    }
                }
            }
        }
    }

    /// The deadlines of what this processor buffers. The flush of a route whose rows may not leave
    /// yet is none of them, however long it has been due.
    pub(super) fn buffer_deadlines(&self) -> Vec<BranchBufferDeadline> {
        let mut deadlines = self
            .input_collectors
            .values()
            .filter_map(RuntimeInputCollector::deadline)
            .collect::<Vec<_>>();
        if self.may_release_held_rows() {
            deadlines.extend(self.operation.output_routes().buffer_deadlines());
        }
        deadlines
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
        if !self.may_release_held_rows() {
            return Ok(false);
        }
        for output in &self.operation.output_routes().routes {
            if output.flush_timer.is_due(clock, snapshot)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn ensure_wasm_instance_for_due_timeout(
        &mut self,
        branch: &BranchRuntime,
        now: Timestamp,
    ) -> bool {
        let RelayProcessorOperationNode::WasmProcessor {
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
            result_roots,
            state_reset,
            failed_timeout_revision,
            ..
        } = &mut self.operation
        else {
            return false;
        };
        if !matches!(state_reset, WasmGuestStateResetFence::Open) {
            return false;
        }
        if ack_map.is_empty() && !result_roots.may_begin() {
            return false;
        }
        if instance.is_some() {
            return true;
        }
        let due = replicated_state
            .next_timeout_deadline()
            .is_some_and(|deadline| deadline <= now);
        let held = replicated_state.held_revision();
        if !due || (*failed_timeout_revision == held && held.is_some()) {
            return false;
        }
        if output_routes.routes.is_empty() {
            return false;
        }
        let Some(guest_input_relay) = self.input_relays.first() else {
            *failed_timeout_revision = held;
            return false;
        };
        let Some(schemas) = wasm_guest_call_schemas(
            branch,
            &self.processor,
            &self.input_relays,
            output_routes,
            ack_map,
        ) else {
            *failed_timeout_revision = held;
            return false;
        };
        if let Err(error) = super::wasm_processor::ensure_wasm_processor_instance(
            super::wasm_processor::WasmInstanceContext {
                branch,
                processor: &self.processor,
                resource,
                resource_version: *resource_version,
                file,
                limits: *limits,
                rejected_state_policy: *rejected_state_policy,
                guest_input_relay,
                input_schema: &schemas.input,
                output_schemas: &schemas.outputs,
                replicated_state,
                execution_now: now,
            },
            compiled,
            instance,
        )
        .await
        {
            *failed_timeout_revision = held;
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                self.kind,
                &self.processor,
                std::iter::empty(),
                &error,
            );
            return false;
        }
        *failed_timeout_revision = None;
        true
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_processor_node_tests.rs"]
mod tests;

/// Whether a branch publishes its live state while it keeps running or as it stops.
#[derive(Debug, Clone, Copy)]
enum LiveStatePublication {
    Running,
    Final,
}

/// Report a window publication that failed as an internal error. It names no row, so no arm
/// handles it and it refuses none: the window keeps every row it confirmed and publishes again
/// next time.
fn report_window_publication_failure(
    branch: &BranchRuntime,
    kind: ModelKind,
    processor: &ModelName,
    error: Report<WindowProcessorError>,
) -> Report<ProcessorLiveStateError> {
    branch.runtime.handle_internal_processor_error_for_acks(
        &branch.domain,
        kind,
        processor,
        [],
        &error,
    );
    error.change_context(ProcessorLiveStateError {
        branch: BranchScope::from(&branch.key),
    })
}
