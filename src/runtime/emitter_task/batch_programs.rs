//! Running an emitter's programs over one batch it took from its relay.
//!
//! Layer: data plane.
//! - **Owns.** The source filter, the ordering groups, the route and the envelopes of one batch, what
//!   becomes of a batch one of them cannot run over at all, and what a drop of the emitter releases
//!   when it ends one of them where it waits.
//! - **Depends on.** The batch context of the emitter's task, the emitter's compiled programs and the
//!   bounded executor they run on.
//! - **Must not know.** When the task runs a batch, how it buffers and publishes what the programs
//!   built, or how a drop reaches it.
//!
//! Each program borrows its batch and resolves none of the batch's acknowledgements while it waits
//! for a worker, a data-path permit or memory. So a drop that ends the wait finds the batch whole and
//! releases it as done, and a row an earlier program answered is never answered again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the emitter's task runs its programs over every batch it takes"
    )
)]

use super::*;
use crate::runtime::filter_map::{
    EmitterFilterMapPlan, FilterMapSettlement, execute_filter_map_plan, settle_filter_map_plan,
};

/// One source batch, with the ordering group of each of its rows when the emitter declares one.
pub(super) struct OrderedEmitterInput {
    pub(super) batch: RelayRecordBatch,
    pub(super) groups: Option<OrderingGroups>,
}

impl EmitterBatchContext<'_> {
    /// How a program runs over a batch the emitter admitted at `execution_now`.
    fn program_run(&self, execution_now: Timestamp) -> ProgramRun<'_> {
        ProgramRun {
            executor: self.runtime.executor(),
            now: execution_now,
            ack_timing: self.remote_ack_timing,
        }
    }

    /// Applies the `WHERE` the emitter writes on `input_relay` to a batch of that relay, and returns
    /// the rows that pass it.
    ///
    /// `None` means no row is left to publish: the filter resolved every one, or the emitter's drop
    /// released them.
    pub(super) async fn filter_source_batch(
        &mut self,
        input_relay: &RelayName,
        batch: RelayRecordBatch,
        side_inputs: &HashMap<String, RuntimeValue>,
        execution_now: Timestamp,
    ) -> Option<RelayRecordBatch> {
        let Some(program) = self.source_filters.get(input_relay) else {
            return Some(batch);
        };
        let operation = MessageErrorOperation::SourceWhere;
        let execution = {
            let execution = std::pin::pin!(execute_filter_map_plan(
                self.program_run(execution_now),
                operation,
                program,
                &batch,
                side_inputs,
            ));
            self.node_drop.cut(execution).await
        };
        let planned = match execution {
            Some(Ok(execution)) => settle_filter_map_plan(
                FilterMapSettlement {
                    now: execution_now,
                    processor_kind: "emitter",
                    processor: self.node.clone(),
                    operation,
                    program,
                    side_inputs,
                },
                batch,
                execution,
            ),
            Some(Err(error)) => Err(PlannedGeneralFailure::new(error, batch.acks)),
            None => {
                self.node_drop.release_batch(batch);
                return None;
            }
        };
        let plan = match planned {
            Ok(plan) => plan,
            Err(failure) => {
                let class = failure.class();
                self.report_batch_failure(
                    failure.acks.iter(),
                    class,
                    &failure
                        .error
                        .change_context(EmitterRuntimeError::SourceFilter {
                            relay: input_relay.clone(),
                        }),
                );
                return None;
            }
        };
        self.deliver_planned_message_errors(plan.message_errors)
            .await;
        plan.batch
    }

    /// Evaluates the ordering group of every row of `batch`, when the emitter declares one.
    ///
    /// `None` means the batch is no longer the emitter's to publish: its groups could not be
    /// evaluated at all, or the emitter's drop released it.
    pub(super) async fn evaluate_ordering_groups(
        &mut self,
        input_relay: &RelayName,
        batch: RelayRecordBatch,
        side_inputs: &HashMap<String, RuntimeValue>,
        execution_now: Timestamp,
    ) -> Option<OrderedEmitterInput> {
        let Some(ordering_group) = self.ordering_group else {
            return Some(OrderedEmitterInput {
                batch,
                groups: None,
            });
        };
        let evaluated = {
            let evaluation = std::pin::pin!(ordering_group.evaluate(
                self.runtime.executor(),
                self.remote_ack_timing,
                input_relay,
                &batch,
                execution_now,
                side_inputs,
            ));
            self.node_drop.cut(evaluation).await
        };
        match evaluated {
            Some(Ok(groups)) => Some(OrderedEmitterInput {
                batch,
                groups: Some(groups),
            }),
            Some(Err(error)) => {
                self.report_batch_failure(
                    batch.acks.iter(),
                    error.current_context().class(),
                    &error,
                );
                None
            }
            None => {
                self.node_drop.release_batch(batch);
                None
            }
        }
    }

    /// Runs the emitter's route over `batch` and resolves the rows it dropped.
    ///
    /// `None` means the batch is no longer the emitter's to publish: the route could not run over it
    /// at all, or the emitter's drop released it.
    pub(super) async fn run_route(
        &mut self,
        filter_map: &CompiledEmitterFilterMapProgram,
        batch: RelayRecordBatch,
        side_inputs: &HashMap<String, RuntimeValue>,
        execution_now: Timestamp,
    ) -> Option<EmitterFilterMapPlan> {
        let executed = {
            let execution = std::pin::pin!(execute_emitter_filter_map(
                self.program_run(execution_now),
                filter_map,
                &batch,
                side_inputs,
            ));
            self.node_drop.cut(execution).await
        };
        let planned = match executed {
            Some(Ok(executed)) => settle_emitter_filter_map(
                self.emitter,
                filter_map,
                batch,
                executed,
                execution_now,
                side_inputs,
            ),
            Some(Err(error)) => Err(PlannedGeneralFailure::new(error, batch.acks)),
            None => {
                self.node_drop.release_batch(batch);
                return None;
            }
        };
        match planned {
            Ok(plan) => Some(plan),
            Err(failure) => {
                self.report_batch_failure(failure.acks.iter(), failure.class(), &failure.error);
                None
            }
        }
    }

    /// `publish_batch` with the envelope of each of its rows, evaluated after the route kept and
    /// finalized them, when the emitter writes one.
    ///
    /// `None` means the batch is no longer the emitter's to publish: its envelopes could not be
    /// evaluated at all, or the emitter's drop released it. A row whose own envelope cannot be
    /// evaluated keeps its reason and is rejected at the send.
    pub(super) async fn with_envelopes(
        &mut self,
        mut publish_batch: EmitterPublishBatch,
        input: EnvelopeInput<'_>,
        side_inputs: &HashMap<String, RuntimeValue>,
        execution_now: Timestamp,
    ) -> Option<EmitterPublishBatch> {
        let Some(envelope) = self.envelope else {
            return Some(publish_batch);
        };
        let evaluated = {
            let evaluation = std::pin::pin!(publish_batch.evaluate_envelopes(
                envelope,
                self.program_run(execution_now),
                input,
                side_inputs,
            ));
            self.node_drop.cut(evaluation).await
        };
        match evaluated {
            Some(Ok(())) => Some(publish_batch),
            Some(Err(error)) => {
                self.report_batch_failure(
                    publish_batch.owed_acks(),
                    error.current_context().class(),
                    &error,
                );
                None
            }
            None => {
                self.node_drop
                    .count_released(publish_batch.release_unresolved_as_done());
                None
            }
        }
    }
}
