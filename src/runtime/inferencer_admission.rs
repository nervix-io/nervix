//! Admission-time inference: one model run for each batch a branch's inferencer admits, before
//! any route, with every route receiving that one result.
//!
//! Layer: data plane.
//! Owns: the `INPUTS` evaluation of an admitted batch, the disposition of every message the model
//! run accepted, refused or failed, one dispatch of the accepted results to every route, and the
//! publication of carried state after the batch.
//! Depends on: compiled VM programs, the branch's inference session and processor output dispatch.
//! Must not know: Models, parsing, placement or durable state formats.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "executes a branch-owned inference plan")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(
        plans,
        reason = "admits batches against compiled programs and prepared native tensor plans"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "processes admitted batches in their branch task's arrival order"
    )
)]

use error_stack::{Report, ResultExt as _};

use super::*;

/// The typed cause of a failure in preparing an admitted batch or running its model.
#[derive(Debug, thiserror::Error)]
pub(super) enum InferencerAdmissionError {
    #[error("the resource store is not attached")]
    ResourceStoreDetached,
    #[error("failed to resolve resource '{resource}@{version}' file '{file}'")]
    ResolveFile {
        resource: ResourceName,
        version: u64,
        file: String,
    },
    #[error("failed to load resource '{resource}@{version}' file '{file}'")]
    LoadModel {
        resource: ResourceName,
        version: u64,
        file: String,
    },
    #[error("failed to build the INPUTS batch")]
    InputsBatch,
    #[error("INPUTS execution failed")]
    InputsExecution,
    #[error("failed to read the INPUTS output")]
    InputsOutput,
    #[error("ONNX execution failed for resource '{resource}@{version}' file '{file}'")]
    Execute {
        resource: ResourceName,
        version: u64,
        file: String,
    },
    #[error("failed to address admitted input row {row}")]
    InputRow { row: usize },
    #[error("the model run returned {outputs} output rows for {accepted} accepted messages")]
    OutputRows { outputs: usize, accepted: usize },
}

/// One inferencer branch taking one admitted batch through its model.
pub(super) struct InferencerAdmission<'a> {
    pub(super) branch: &'a mut BranchRuntime,
    pub(super) processor: &'a ModelName,
    pub(super) output_routes: &'a mut RelayProcessorOutputsNode,
    pub(super) resource: &'a ResourceName,
    pub(super) resource_version: u64,
    pub(super) file: &'a str,
    pub(super) program: &'a CompiledProgramWithMaterializedInterest,
    pub(super) prepared: &'a Arc<inferencer::PreparedInference>,
    pub(super) session: &'a mut inferencer::InferenceSession,
    pub(super) materialized_values: &'a HashMap<String, RuntimeValue>,
    pub(super) execution_now: Timestamp,
}

/// A message that failed before it had a model result, with the inferencer's own error.
struct FailedInput {
    row: usize,
    error: RaisedMessageError,
}

/// Inference reports a route failure with the admitted message its generated row came from:
/// output row `i` of the dispatched batch was generated from admitted row `rows[i]`.
#[derive(Clone, Copy)]
pub(super) struct AdmittedInputRows<'a> {
    batch: &'a RelayRecordBatch,
    rows: &'a [usize],
}

impl<'a> AdmittedInputRows<'a> {
    pub(super) fn new(batch: &'a RelayRecordBatch, rows: &'a [usize]) -> Self {
        Self { batch, rows }
    }
}

impl processor_output::ProcessorOutputErrorSource for AdmittedInputRows<'_> {
    fn error_input(
        &self,
        _dispatched: &RelayRecordBatch,
        row: usize,
    ) -> error_stack::Result<RuntimeRow, relay_batch::RelayRecordBatchError> {
        let Some(admitted) = self.rows.get(row) else {
            return Err(Report::new(
                relay_batch::RelayRecordBatchError::SelectedRowOutOfBounds {
                    row,
                    batch_rows: self.rows.len(),
                },
            ));
        };
        self.batch.runtime_row(*admitted)
    }
}

impl inferencer::MessageRefusal {
    /// The value-free error a message the model run refused alone carries to the inferencer's
    /// error arms. No native diagnostic or tensor value is copied into it.
    fn message_error(self, execution_now: Timestamp) -> RaisedMessageError {
        let (class, message) = match self {
            Self::Input => (
                MessageErrorClass::VALIDATION,
                "the mapped INPUTS of this row do not form the declared input tensors".to_owned(),
            ),
            Self::Model { status } => (
                MessageErrorClass::REFUSED,
                format!("the ONNX model refused this row with status {status:?}"),
            ),
            // An output of the wrong shape is the model breaking its declared contract.
            Self::Output => (
                MessageErrorClass::INTERNAL,
                "the ONNX model returned an invalid output tensor for this row".to_owned(),
            ),
            Self::WorkingSet => (
                MessageErrorClass::LIMIT,
                "the model outputs of this row exceed the configured relay operation limit"
                    .to_owned(),
            ),
        };
        raised_message_error(
            execution_now,
            class,
            message,
            MessageErrorOperation::Inferencer,
            None,
            [],
        )
    }
}

impl<'a> InferencerAdmission<'a> {
    /// The branch task awaits each admitted batch, so neither another batch nor a route timer runs
    /// the model while this one does. Only this operation owns the allocation of its future.
    pub(super) fn admit(
        self,
        batch: RelayRecordBatch,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(self.admit_batch(batch))
    }

    async fn admit_batch(mut self, mut batch: RelayRecordBatch) {
        let executed = match self.prepare_inputs(&batch).await {
            Ok(executed) => executed,
            Err(error) => {
                let acks = std::mem::take(&mut batch.acks);
                self.handle_input_errors(
                    &batch,
                    acks.into_rows().into_iter().enumerate(),
                    MessageErrorClass::INTERNAL,
                    format!("{error:#}"),
                )
                .await;
                return;
            }
        };
        let mut input_failures = Vec::new();
        let mut mapped_rows = Vec::with_capacity(batch.acks.len());
        for row in 0..batch.acks.len() {
            if let Some(error) = executed.batch.errors().row(row).first() {
                input_failures.push(FailedInput {
                    row,
                    error: self.program.structured_side_error(
                        self.execution_now,
                        "inferencer INPUTS evaluation refused this row".to_owned(),
                        error.span,
                        MessageErrorOperation::Inferencer,
                    ),
                });
                continue;
            }
            mapped_rows.push(row);
        }
        let run = if mapped_rows.is_empty() {
            Ok(inferencer::InferenceRun::default())
        } else {
            match vm_typed_batch_selected_rows_to_runtime_batch(&executed.batch, &mapped_rows) {
                Ok(mapped) => Ok(self
                    .branch
                    .remote_ack_timing
                    .keep_alive_while_pending(
                        &*batch.acks,
                        self.session
                            .run(&self.branch.executor, self.prepared, &mapped),
                    )
                    .await),
                Err(error) => Err(error.change_context(InferencerAdmissionError::InputsOutput)),
            }
        };
        drop(executed);
        let mut acks = std::mem::take(&mut batch.acks)
            .into_rows()
            .into_iter()
            .map(Some)
            .collect::<Vec<_>>();
        let mut run = match run {
            Ok(run) => run,
            Err(error) => {
                let rows = mapped_rows
                    .iter()
                    .copied()
                    .filter_map(|row| acks[row].take().map(|ack| (row, ack)));
                self.handle_input_errors(
                    &batch,
                    rows,
                    MessageErrorClass::INTERNAL,
                    format!("{error:#}"),
                )
                .await;
                inferencer::InferenceRun::default()
            }
        };
        let accepted = run
            .accepted
            .iter()
            .map(|row| mapped_rows[*row])
            .collect::<Vec<_>>();
        // The branch publishes the state before anything the model answered leaves it, so whoever
        // sees an output finds its state in the next save.
        if run.advanced
            && let Some(carried) = self.session.carried()
        {
            carried.publish();
        }
        if let Some(outputs) = run.outputs.take() {
            self.dispatch(&batch, &mut acks, outputs, &accepted).await;
        }
        for refused in run.refused {
            input_failures.push(FailedInput {
                row: mapped_rows[refused.row],
                error: refused.refusal.message_error(self.execution_now),
            });
        }
        input_failures.sort_by_key(|failure| failure.row);
        for failure in input_failures {
            let Some(row_acks) = acks[failure.row].take() else {
                continue;
            };
            self.handle_input_error(&batch, failure.row, row_acks, failure.error)
                .await;
        }
        for failed in run.failed {
            let class = match failed.error.current_context() {
                inferencer::InferencerError::Refused { .. } => MessageErrorClass::REFUSED,
                _ => MessageErrorClass::INTERNAL,
            };
            let error = failed.error.change_context(self.execute_failure());
            let rows = failed.rows.into_iter().filter_map(|index| {
                let row = mapped_rows[index];
                acks[row].take().map(|ack| (row, ack))
            });
            self.handle_input_errors(&batch, rows, class, format!("{error:#}"))
                .await;
        }
    }

    /// Load the branch's session from the resource version the inferencer pins. A failed load
    /// leaves the session empty so the next batch can try again.
    async fn load_session(
        &mut self,
        batch: &RelayRecordBatch,
    ) -> error_stack::Result<(), InferencerAdmissionError> {
        let store = self
            .branch
            .runtime
            .inner
            .resource_store
            .load_full()
            .ok_or_else(|| Report::new(InferencerAdmissionError::ResourceStoreDetached))?;
        let id = ResourceId::new(
            self.branch.domain.clone(),
            self.resource.clone(),
            self.resource_version,
        );
        let path = store
            .resolve_content_path(&id, self.file)
            .change_context_lazy(|| InferencerAdmissionError::ResolveFile {
                resource: self.resource.clone(),
                version: self.resource_version,
                file: self.file.to_owned(),
            })?;
        let model = inferencer::ModelIdentity {
            resource: id,
            file: self.file.to_owned(),
        };
        let models = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a branch takes its model's session once, before the first batch it runs the model for",
            self.branch.runtime.models_of(&self.branch.domain)
        );
        self.branch
            .remote_ack_timing
            .keep_alive_while_pending(
                &*batch.acks,
                self.session
                    .load(&self.branch.executor, &models, &model, &path, self.prepared),
            )
            .await
            .change_context_lazy(|| InferencerAdmissionError::LoadModel {
                resource: self.resource.clone(),
                version: self.resource_version,
                file: self.file.to_owned(),
            })
    }

    /// Prepare the model session and evaluate `INPUTS` once over the admitted batch.
    async fn prepare_inputs(
        &mut self,
        batch: &RelayRecordBatch,
    ) -> error_stack::Result<nervix_vm::ExecutionResult, InferencerAdmissionError> {
        if self.session.needs_load() {
            self.load_session(batch).await?;
        }
        let side_inputs = HashMap::default();
        let lookup_columns = HashMap::default();
        let projected = project_vm_input_batch(
            &self.program.compiled.input_schema,
            &VmInputProjectionSources {
                carrier: &batch.batch,
                namespace_batches: &[],
                strict_namespaces: &[],
                keys: &batch.keys,
                side_inputs: &side_inputs,
                ingest_metadata: None,
                lookup_columns: &lookup_columns,
                uninitialized: None,
            },
            None,
        )
        .change_context(InferencerAdmissionError::InputsBatch)?;
        self.branch
            .remote_ack_timing
            .keep_alive_while_pending(
                &*batch.acks,
                execute_program_with_selection_in_context(
                    &self.branch.executor,
                    &self.program.compiled,
                    &projected,
                    &VmExecutionContext {
                        now: self.execution_now,
                        injector: None,
                    },
                ),
            )
            .await
            .change_context(InferencerAdmissionError::InputsExecution)
    }

    /// Hand the accepted messages' outputs to every route at once, and release the inferencer's
    /// own share of each message once its routes have taken theirs.
    async fn dispatch(
        &mut self,
        batch: &RelayRecordBatch,
        acks: &mut [Option<AckSet>],
        outputs: RuntimeRecordBatch,
        accepted: &[usize],
    ) {
        let output_rows = outputs.batch().num_rows();
        if output_rows != accepted.len() {
            let failure = InferencerAdmissionError::OutputRows {
                outputs: output_rows,
                accepted: accepted.len(),
            };
            let rows = accepted
                .iter()
                .copied()
                .filter_map(|row| acks[row].take().map(|ack| (row, ack)));
            self.handle_input_errors(
                batch,
                rows,
                MessageErrorClass::INTERNAL,
                failure.to_string(),
            )
            .await;
            return;
        }
        let mut accepted_acks = Vec::with_capacity(accepted.len());
        for row in accepted {
            accepted_acks.push(
                acks[*row]
                    .take()
                    .verified("each admitted message is accepted, refused or failed exactly once"),
            );
        }
        let metadata = batch
            .metadata
            .take(accepted)
            .verified("accepted rows are rows of the admitted batch");
        let generated = RelayRecordBatch::from_filtered_parts(
            batch.key.clone(),
            outputs,
            metadata,
            accepted_acks,
        )
        .verified("the check above matched the outputs, metadata and acknowledgements row for row");
        let dispatched = processor_output::dispatch_selected_processor_outputs(
            ProcessorOutputDispatchContext {
                branch: &mut *self.branch,
                node_kind: ModelKind::Inferencer,
                entity_kind: ModelKind::Inferencer,
                processor: self.processor,
                materialized_state: ProcessorMaterializedState::Admitted(self.materialized_values),
                execution_now: self.execution_now,
            },
            &mut *self.output_routes,
            generated,
            None,
            false,
            AdmittedInputRows::new(batch, accepted),
        )
        .await;
        // Each route took its own share of every message it forwarded or buffered, so the
        // inferencer releases the share it was handed. Failed routes settle their own shares
        // through the error policy; the result retains only shares handed on by other routes.
        if let Some(dispatched) = dispatched {
            for acks in dispatched {
                acks.ack_success();
            }
        }
    }

    /// Offer an early failure to the inferencer's own arms with the original input and its
    /// acknowledgement.
    async fn handle_input_error(
        &self,
        batch: &RelayRecordBatch,
        row: usize,
        acks: AckSet,
        error: RaisedMessageError,
    ) {
        nervix_primitives::task::consume_budget().await;
        let record = match batch.runtime_row(row) {
            Ok(record) => record,
            Err(failure) => {
                self.branch
                    .runtime
                    .handle_internal_processor_error_for_acks(
                        &self.branch.domain,
                        ModelKind::Inferencer,
                        self.processor,
                        std::iter::once(&acks),
                        &failure.change_context(InferencerAdmissionError::InputRow { row }),
                    );
                return;
            }
        };
        let handling = MessageErrorHandling {
            executor: &self.branch.executor,
            routing: self.branch.routing_snapshot.as_deref(),
            domain: &self.branch.domain,
            node_kind: ModelKind::Inferencer,
            node: self.processor,
            arms: Some(ErrorArmsSite::Node),
            message: RelayMessage {
                key: batch.key.clone(),
                record,
                acks,
            },
            error,
            partial_output: None,
            materialized_state: self.materialized_values.clone(),
            ingest_metadata: None,
            execution_now: self.execution_now,
        };
        // Keep the rule interpreter's future out of the batch's stack frame. The
        // allocation happens only when an input fails.
        Box::pin(
            self.branch
                .runtime
                .handle_structured_message_error(handling),
        )
        .await;
    }

    /// Give each input affected by one batch failure its own error and settlement.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies iteration over the admitted rows this failure affects"
        )
    )]
    async fn handle_input_errors(
        &self,
        batch: &RelayRecordBatch,
        rows: impl IntoIterator<Item = (usize, AckSet)>,
        class: MessageErrorClass,
        reason: String,
    ) {
        for (row, acks) in rows {
            let error = raised_message_error(
                self.execution_now,
                class,
                reason.clone(),
                MessageErrorOperation::Inferencer,
                None,
                [],
            );
            self.handle_input_error(batch, row, acks, error).await;
        }
    }

    fn execute_failure(&self) -> InferencerAdmissionError {
        InferencerAdmissionError::Execute {
            resource: self.resource.clone(),
            version: self.resource_version,
            file: self.file.to_owned(),
        }
    }
}

#[cfg(test)]
mod tests;
