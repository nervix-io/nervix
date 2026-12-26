//! `REQUIRED WAIT` resolution, queue draining, and resolved-batch delivery for an emitter task.
//!
//! Layer: data plane.
//! - **Owns.** Driving `RequiredWaitQueue` for newly arrived batches and waking parked batches in
//!   strict FIFO order, plus preparing and delivering each resolved batch to the emitter's buffer
//!   or connector.
//! - **Depends on.** `EmitterTaskLoop`, `RequiredWaitQueue`, `EmitterBatchContext`,
//!   `EmitterTaskState`, and `NodeDrop`.
//! - **Must not know.** How a domain stop is coordinated across nodes, how Plexus declares an
//!   emitter, or connector-specific transport protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "each arrived or resumed batch runs through this path inside the emitter task \
                  loop"
    )
)]

use super::*;

impl EmitterTaskLoop<'_> {
    /// Prepares one resolved batch for publication while keeping buffered-work acknowledgements
    /// alive if program evaluation waits.
    async fn prepare_resolved_input(
        &mut self,
        source: &RelayName,
        resolved: ResolvedEmitterInput,
    ) -> Option<EmitterPublishBatch> {
        let processing = self.batch_context.prepare_resolved(source, resolved);
        futures_util::pin_mut!(processing);
        loop {
            nervix_primitives::task::consume_budget().await;
            let wake = self
                .state
                .keepalive
                .wake(RuntimeWake::never(), self.state.retry.is_active());
            nervix_primitives::select! {
                result = &mut processing => break result,
                result = wake.wait() => {
                    result.assured("a physical-only keepalive wake has no logical clock failure");
                    self.state.keep_buffered_work_alive();
                }
            }
        }
    }

    /// Resolves one newly arrived batch against `required_wait` and, when ready, prepares and
    /// buffers or publishes it while holding its quiesce work guard.
    pub(super) async fn handle_arrived_batch(
        &mut self,
        input_relay: RelayName,
        batch: RelayRecordBatch,
        wait_for_required_state: bool,
        work: Option<NodeQuiesceWorkGuard>,
        flush_policy_updates: &mut watch::Receiver<FlushPolicy>,
    ) -> Option<EmitterEnding> {
        let dependency_error_acks = batch.acks.clone();
        let handles = MaterializedDomainHandles {
            routing: &mut *self.batch_context.routing,
            domain_clock: self.batch_context.domain_clock,
            domain: self.batch_context.domain,
        };
        let resolution = {
            let resolve = std::pin::pin!(self.required_wait.resolve_arrived(
                self.batch_context.runtime,
                handles,
                input_relay,
                self.batch_context.materialized_state,
                batch,
                wait_for_required_state,
                work,
            ));
            self.batch_context.node_drop.cut(resolve).await
        };
        let Some(resolution) = resolution else {
            self.batch_context
                .node_drop
                .release_shares(&dependency_error_acks);
            return Some(EmitterEnding::Discard);
        };
        match resolution {
            RequiredWaitResolution::Ready {
                input_relay,
                batch,
                values,
                execution_now,
                work,
            } => {
                self.deliver_resolved_batch(
                    input_relay,
                    ResolvedEmitterInput {
                        batch,
                        materialized_values: values,
                        execution_now,
                    },
                    work,
                    flush_policy_updates,
                )
                .await
            }
            RequiredWaitResolution::Failed { error, error_acks } => {
                if self.context.cut_report.keeps_failures() {
                    self.context
                        .cut_report
                        .count_kept_failures(error_acks.len().arch_into());
                    let reason = format!("{error}");
                    for ack in &error_acks {
                        ack.no_ack(reason.clone());
                    }
                } else {
                    self.batch_context
                        .runtime
                        .handle_internal_processor_error_for_acks(
                            self.batch_context.domain,
                            ModelKind::Emitter,
                            self.batch_context.emitter,
                            error_acks.iter(),
                            &error,
                        );
                }
                None
            }
            RequiredWaitResolution::Waiting
            | RequiredWaitResolution::Finished
            | RequiredWaitResolution::Empty => None,
        }
    }

    /// Drains ready batches from the front of `required_wait` in strict FIFO order until the queue
    /// is empty, the front batch still lacks required state, or a drop/teardown ends the loop.
    pub(super) async fn drain_ready_required_wait(
        &mut self,
        flush_policy_updates: &mut watch::Receiver<FlushPolicy>,
    ) -> Option<EmitterEnding> {
        while !self.required_wait.is_empty() {
            nervix_primitives::task::consume_budget().await;
            if self.batch_context.node_drop.is_requested() {
                return Some(EmitterEnding::Discard);
            }
            if self.context.cut_report.is_asked() {
                return Some(EmitterEnding::Teardown);
            }
            if self.context.cut_report.keeps_failures() {
                return None;
            }
            let handles = MaterializedDomainHandles {
                routing: &mut *self.batch_context.routing,
                domain_clock: self.batch_context.domain_clock,
                domain: self.batch_context.domain,
            };
            let resolution = {
                let resolve = std::pin::pin!(self.required_wait.resolve_front(
                    self.batch_context.runtime,
                    handles,
                    self.batch_context.materialized_state,
                ));
                self.batch_context.node_drop.cut(resolve).await
            };
            let Some(resolution) = resolution else {
                return Some(EmitterEnding::Discard);
            };
            match resolution {
                RequiredWaitResolution::Ready {
                    input_relay,
                    batch,
                    values,
                    execution_now,
                    work,
                } => {
                    if let Some(ending) = self
                        .deliver_resolved_batch(
                            input_relay,
                            ResolvedEmitterInput {
                                batch,
                                materialized_values: values,
                                execution_now,
                            },
                            work,
                            flush_policy_updates,
                        )
                        .await
                    {
                        return Some(ending);
                    }
                }
                RequiredWaitResolution::Failed { error, error_acks } => {
                    if self.context.cut_report.keeps_failures() {
                        self.context
                            .cut_report
                            .count_kept_failures(error_acks.len().arch_into());
                        let reason = format!("{error}");
                        for ack in &error_acks {
                            ack.no_ack(reason.clone());
                        }
                    } else {
                        self.batch_context
                            .runtime
                            .handle_internal_processor_error_for_acks(
                                self.batch_context.domain,
                                ModelKind::Emitter,
                                self.batch_context.emitter,
                                error_acks.iter(),
                                &error,
                            );
                    }
                }
                RequiredWaitResolution::Finished => {}
                RequiredWaitResolution::Waiting | RequiredWaitResolution::Empty => break,
            }
        }
        None
    }

    /// Evaluates and buffers or publishes one resolved input batch, holding `work` as admitted
    /// work until the batch has entered the emitter buffer or finished publishing.
    async fn deliver_resolved_batch(
        &mut self,
        input_relay: RelayName,
        resolved: ResolvedEmitterInput,
        _work: Option<NodeQuiesceWorkGuard>,
        flush_policy_updates: &mut watch::Receiver<FlushPolicy>,
    ) -> Option<EmitterEnding> {
        let fault_injection = self.fault_injection;
        let accepted_input = self.accepted_input;
        self.batch_context.in_hand = 1;
        let prepared = {
            let processing = std::pin::pin!(self.prepare_resolved_input(&input_relay, resolved));
            fault_injection
                .run_accepted_processor_input(accepted_input, processing)
                .await
        };
        self.batch_context.in_hand = 0;
        let publish_batch = prepared?;
        // Processing can wait for an executor. Use the policy published during that wait before
        // adding the prepared batch to the buffer.
        self.apply_pending_flush_policy(flush_policy_updates);
        self.state.keepalive.include_batch(&publish_batch);

        if self.interaction.is_draining() {
            if let Err(error) = self
                .state
                .buffer
                .retain_without_cadence(publish_batch.clone())
            {
                let reason = emitter_error_message(&error);
                let failure = EmitterBatchFailure::of(&error, self.codec.is_some());
                self.batch_context
                    .handle_publish_error_batch(publish_batch, reason, failure)
                    .await;
            } else if !self.interaction.is_terminal_drain() {
                self.state.retry.include_acks(publish_batch.merged_acks());
            }
            return None;
        }

        if self.state.retry.is_active()
            || emitter_unavailable_reason(
                &self.state.connector,
                self.fault_injection,
                &self.context.emitter,
            )
            .is_some()
        {
            let unavailable = emitter_unavailable_reason(
                &self.state.connector,
                self.fault_injection,
                &self.context.emitter,
            );
            if let Err(error) = self.state.buffer.push(self.context, publish_batch.clone()) {
                let reason = emitter_error_message(&error);
                let failure = EmitterBatchFailure::of(&error, self.codec.is_some());
                self.batch_context
                    .handle_publish_error_batch(publish_batch, reason, failure)
                    .await;
                return None;
            }
            self.state.retry.include_acks(publish_batch.merged_acks());
            // A batch the emitter holds because it cannot reach its destination at all has failed
            // its first attempt. One that only waits for a retry already scheduled has not been
            // attempted yet.
            if let Some(reason) = unavailable.as_deref() {
                self.state.give_up.record_unavailable(
                    &mut self.state.buffer,
                    reason,
                    self.state.connector.unavailable_code(),
                );
            }
            if !self.state.retry.is_active() {
                self.state.retry.defer(
                    self.context,
                    EmitterRetryDeferral {
                        cause: self.state.connector.retry_cause(),
                        wait: self
                            .state
                            .connector
                            .installation_retry_delay(&mut self.state.backoff),
                        acks: self.state.connector.pending_acks(&self.state.buffer),
                        waiting_for_stall_clear: self
                            .fault_injection
                            .emitter_should_stall(&self.context.emitter),
                        reason: unavailable.as_deref(),
                        kind: self.state.connector.installation_retry_kind(),
                        give_up_at: self.state.next_give_up(),
                        hint: None,
                    },
                );
                if let Some(reason) = unavailable.as_deref() {
                    self.context
                        .report_publish_error(&self.connector_label, reason);
                }
            }
            self.state.reconnect_on_wake |= self.state.connector.unavailable_reason().is_some();
            return None;
        }

        let mut pending_batch = Some(publish_batch);
        let publish_result = {
            let EmitterTaskState {
                connector,
                buffer,
                backoff,
                give_up,
                ..
            } = &mut self.state;
            let mut control = EmitterPublishControl {
                fault_injection: self.fault_injection,
                shutdown_rx: &mut *self.shutdown_rx,
                stop_rx: &mut *self.stop_rx,
                backoff,
                give_up,
            };
            // The buffer takes the batch before the publish begins, so a drop that ends it finds
            // the batch there.
            let publish = std::pin::pin!(
                connector.publish_batch(
                    self.context,
                    &mut control,
                    buffer,
                    pending_batch
                        .as_ref()
                        .verified("this branch only runs while a batch is pending")
                        .clone(),
                )
            );
            self.batch_context.node_drop.cut(publish).await
        };
        let Some(publish_result) = publish_result else {
            return Some(EmitterEnding::Discard);
        };
        self.state
            .handle_publish_result(
                publish_result,
                &mut pending_batch,
                self.context,
                &mut self.batch_context,
                EmitterPublishOutcomeContext {
                    emitter_label: &self.connector_label,
                    codec_route: self.codec.is_some(),
                    error_report: EmitterPublishErrorReport::Publish,
                },
            )
            .await;
        None
    }
}
