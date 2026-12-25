//! Columnar filter-map execution.
//!
//! Layer: data plane.
//! - **Owns.** VM input projection, filter evaluation and route-local output construction.
//! - **Depends on.** Compiled programs, Arrow batches and explicit execution timestamps.
//! - **Must not know.** Plexus source, scheduling decisions or connector I/O.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use arrow_buffer::BooleanBufferBuilder;
use error_stack::ResultExt as _;
use nervix_connector::{PropertyValue, TypedRecordHeader};
use nervix_models::{DecimalType, DecimalValue, HeaderValues};

use super::*;

const SELECTED_ROW_IS_IN_ITS_BATCH: &str =
    "the program selects rows of this batch, which has one acknowledgement set for every row";

/// The provider and domain time of a program over data this owner has accepted.
/// Its VM operation binds the executor's waiting capability before leaving this task.
#[derive(Clone, Copy)]
pub(super) struct ProgramRun<'a> {
    pub(super) executor: &'a Executor,
    pub(super) now: Timestamp,
    /// The installed remote acknowledgement timing the owner kept, which the run reports the
    /// accepted data's acknowledgements alive by while its program waits.
    pub(super) ack_timing: &'a SharedRemoteAckTiming,
}

/// The outcome of one filter-map program over a single record.
#[cfg(test)]
pub(super) async fn execute_filter_map_on_record(
    filter_map: &CompiledProgramWithMaterializedInterest,
    record: RuntimeRow,
    branch_key: Option<&BranchKey>,
    filter_map_metadata: Option<&IngestFilterMapMetadata>,
    side_inputs: &HashMap<String, RuntimeValue>,
    execution_now: Timestamp,
) -> PlannedGeneralResult<SingleRecordFilterMapOutcome> {
    let keys = vec![branch_key.cloned()];
    let metadata = RecordMetadataColumns::from_rows([record.metadata().clone()]);
    let carrier = record.one_row_batch();
    let outcome = evaluate_filter_map_on_batch(
        &Executor::default(),
        &SharedRemoteAckTiming::default(),
        filter_map,
        FilterMapOutcomeInputs {
            carrier: &carrier,
            record_metadata: &metadata,
            keys: &keys,
            filter_map_metadata,
            side_inputs,
        },
        execution_now,
    )
    .await?
    .into_iter()
    .next()
    .verified("this call passes a single record, and filter-map answers one outcome per record");
    Ok(outcome)
}

/// Runs one filter-map program over a whole group of records in a single VM execution
/// and returns one outcome per input record, in input row order.
///
/// The columnar VM already filters many rows at once: `ExecutionResult::selected_rows`
/// carries the input row index behind every surviving output row. Walking that mapping
/// is what keeps message-error attribution and ack identity tied to the record each
/// outcome came from, so a group never has to be evaluated a row at a time.
pub(super) struct FilterMapOutcomeInputs<'a> {
    pub(super) carrier: &'a RuntimeRecordBatch,
    pub(super) record_metadata: &'a RecordMetadataColumns,
    pub(super) keys: &'a [Option<BranchKey>],
    pub(super) filter_map_metadata: Option<&'a IngestFilterMapMetadata>,
    pub(super) side_inputs: &'a HashMap<String, RuntimeValue>,
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "external Arrow access and the admitted expression executor own their generic \
                  effects"
    )
)]
pub(super) async fn evaluate_filter_map_on_batch(
    executor: &Executor,
    ack_timing: &SharedRemoteAckTiming,
    filter_map: &CompiledProgramWithMaterializedInterest,
    inputs: FilterMapOutcomeInputs<'_>,
    execution_now: Timestamp,
) -> PlannedGeneralResult<Vec<SingleRecordFilterMapOutcome>> {
    let FilterMapOutcomeInputs {
        carrier,
        record_metadata,
        keys,
        filter_map_metadata,
        side_inputs,
    } = inputs;
    let operation = MessageErrorOperation::Set;
    let row_count = carrier.batch().num_rows();
    if row_count == 0 {
        return Ok(Vec::new());
    }
    if record_metadata.len() != row_count {
        return Err(Report::new(PlannedGeneralError::SidecarRowCount {
            operation,
            sidecar: PlannedSidecar::RuntimeMetadata,
            expected: row_count,
            found: record_metadata.len(),
        }));
    }
    if keys.len() != row_count {
        return Err(Report::new(PlannedGeneralError::SidecarRowCount {
            operation,
            sidecar: PlannedSidecar::BranchKeys,
            expected: row_count,
            found: keys.len(),
        }));
    }
    if let Some(metadata) = filter_map_metadata
        && metadata.len() != row_count
    {
        return Err(Report::new(PlannedGeneralError::SidecarRowCount {
            operation,
            sidecar: PlannedSidecar::IngestMetadata,
            expected: row_count,
            found: metadata.len(),
        }));
    }
    // The records carry no acknowledgement, so the run has none to keep alive.
    let executed = execute_filter_map_program_on_batch(
        ProgramRun {
            executor,
            now: execution_now,
            ack_timing,
        },
        filter_map,
        FilterMapBatchInputs {
            carrier,
            namespace_batches: &[],
            keys,
            side_inputs,
            ingest_metadata: filter_map_metadata,
        },
        &[],
        None,
    )
    .await?;
    if executed.selected_rows.len() != executed.batch.row_count() {
        return Err(Report::new(PlannedGeneralError::SelectedRowCount {
            operation,
            produced: executed.batch.row_count(),
            selected: executed.selected_rows.len(),
        }));
    }
    // Rows the program filtered out never appear in `selected_rows`, so starting every
    // record at `Filtered` and overwriting the survivors keeps the result row-aligned
    // with the input without a second pass over the predicate.
    let mut outcomes = (0..row_count)
        .map(|_| SingleRecordFilterMapOutcome::Filtered)
        .collect::<Vec<_>>();
    let state_snapshot = relay_state_snapshot_from_side_inputs(side_inputs);
    let mut successful_output_rows = Vec::new();
    let mut successful_input_rows = Vec::new();
    for (output_row, input_row) in executed.selected_rows.iter().enumerate() {
        // The metadata entry is read only to prove the selected row is inside the input; the
        // outcome slot is what this loop writes.
        let (Some(slot), Some(_)) = (outcomes.get_mut(input_row), record_metadata.row(input_row))
        else {
            return Err(Report::new(PlannedGeneralError::SelectedRowOutOfBounds {
                operation,
                row: input_row,
                rows: row_count,
            }));
        };
        if let Some(side_error) = executed.batch.errors().row(output_row).first() {
            *slot = SingleRecordFilterMapOutcome::MessageError {
                error: filter_map.structured_side_error(
                    execution_now,
                    format!(
                        "FILTER-MAP side error {}: {} at {}",
                        side_error.code().as_str(),
                        side_error.reason,
                        side_error.span
                    ),
                    side_error.span,
                    MessageErrorOperation::Set,
                ),
                partial_output: captured_partial_output(&executed.batch, output_row),
                materialized_state: state_snapshot.clone(),
            };
            continue;
        }
        successful_output_rows.push(output_row);
        successful_input_rows.push(input_row);
    }
    if !successful_output_rows.is_empty() {
        let output_batch = Arc::new(
            vm_typed_batch_selected_rows_to_runtime_batch(&executed.batch, &successful_output_rows)
                .change_context(PlannedGeneralError::MaterializeOutput { operation })?,
        );
        for (output_row, input_row) in successful_input_rows.into_iter().enumerate() {
            outcomes[input_row] = SingleRecordFilterMapOutcome::Output(
                RuntimeRow::new(
                    output_batch.clone(),
                    output_row,
                    record_metadata
                        .row(input_row)
                        .verified("selected input rows were checked against metadata above"),
                )
                .change_context(PlannedGeneralError::MaterializeOutput { operation })?,
            );
        }
    }
    Ok(outcomes)
}

#[derive(Debug, Clone, Copy)]
pub(super) struct InferencerFilterMapTensors<'a> {
    pub(super) output_schema: &'a [InferencerTensorDeclaration],
}

impl InferencerFilterMapTensors<'_> {
    pub(super) fn output_arrow_schema(&self) -> StdArc<arrow_schema::Schema> {
        StdArc::new(arrow_schema::Schema::new(
            self.output_schema
                .iter()
                .map(|declaration| {
                    arrow_schema::Field::new(
                        &declaration.tensor,
                        declaration.schema.message_type().arrow_data_type(),
                        false,
                    )
                })
                .collect::<Vec<_>>(),
        ))
    }
}

pub(super) fn expression_reads_sensitive_source(
    expression: &nervix_models::Expression,
    sensitivity: &VmSchemaSensitivity,
) -> bool {
    match expression {
        nervix_models::Expression::Literal(_) => false,
        nervix_models::Expression::Field(reference) => {
            matches!(
                reference.scope,
                nervix_models::FieldScope::Bare | nervix_models::FieldScope::Input
            ) && sensitivity.is_sensitive(reference.field.as_str())
        }
        nervix_models::Expression::Unary { expression, .. }
        | nervix_models::Expression::Conversion { expression, .. }
        | nervix_models::Expression::JsonValue {
            document: expression,
            ..
        }
        | nervix_models::Expression::TryJsonValue {
            document: expression,
            ..
        }
        | nervix_models::Expression::JsonExists {
            document: expression,
            ..
        } => expression_reads_sensitive_source(expression, sensitivity),
        nervix_models::Expression::Binary { left, right, .. } => {
            expression_reads_sensitive_source(left, sensitivity)
                || expression_reads_sensitive_source(right, sensitivity)
        }
        nervix_models::Expression::Call {
            function,
            arguments,
            ..
        } => {
            !function.as_str().eq_ignore_ascii_case("leak_sensitive")
                && arguments
                    .iter()
                    .any(|argument| expression_reads_sensitive_source(argument, sensitivity))
        }
        nervix_models::Expression::UdfCall { arguments, .. } => arguments
            .iter()
            .any(|argument| expression_reads_sensitive_source(argument, sensitivity)),
        nervix_models::Expression::Array(items) => items
            .iter()
            .any(|item| expression_reads_sensitive_source(item, sensitivity)),
        nervix_models::Expression::If {
            condition,
            then_result,
            else_result,
        } => {
            expression_reads_sensitive_source(condition, sensitivity)
                || expression_reads_sensitive_source(then_result, sensitivity)
                || expression_reads_sensitive_source(else_result, sensitivity)
        }
        nervix_models::Expression::Case {
            operand,
            branches,
            else_result,
        } => {
            operand
                .as_deref()
                .is_some_and(|operand| expression_reads_sensitive_source(operand, sensitivity))
                || branches.iter().any(|branch| {
                    expression_reads_sensitive_source(&branch.when, sensitivity)
                        || expression_reads_sensitive_source(&branch.result, sensitivity)
                })
                || else_result.as_deref().is_some_and(|else_result| {
                    expression_reads_sensitive_source(else_result, sensitivity)
                })
        }
        nervix_models::Expression::Membership { operand, set, .. } => {
            expression_reads_sensitive_source(operand, sensitivity)
                || set
                    .iter()
                    .any(|element| expression_reads_sensitive_source(element, sensitivity))
        }
        nervix_models::Expression::Range {
            operand, low, high, ..
        } => {
            expression_reads_sensitive_source(operand, sensitivity)
                || expression_reads_sensitive_source(low, sensitivity)
                || expression_reads_sensitive_source(high, sensitivity)
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "external Arrow access and the admitted expression executor own their generic \
                  effects"
    )
)]
pub(super) async fn plan_filter_map_messages(
    run: ProgramRun<'_>,
    processor_kind: &str,
    processor: impl Into<ModelName>,
    operation: MessageErrorOperation,
    program: &CompiledProgramWithMaterializedInterest,
    batch: RelayRecordBatch,
    side_inputs: &HashMap<String, RuntimeValue>,
) -> Result<FilterMapPlan, PlannedGeneralFailure> {
    let execution =
        match execute_filter_map_plan(run, operation, program, &batch, side_inputs).await {
            Ok(execution) => execution,
            Err(error) => return Err(PlannedGeneralFailure::new(error, batch.acks)),
        };
    settle_filter_map_plan(
        FilterMapSettlement {
            now: run.now,
            processor_kind,
            processor: processor.into(),
            operation,
            program,
            side_inputs,
        },
        batch,
        execution,
    )
}

/// What a filter-map program decided for a batch, before any of the batch's acknowledgements is
/// resolved: the rows it selected and what it built for each.
pub(super) struct FilterMapExecution {
    result: nervix_vm::ExecutionResult,
}

/// Runs `program` over `batch`, which it only borrows: computes the program's lookups and executes
/// it, keeping the batch's acknowledgements alive while either waits for a worker or for memory.
///
/// It resolves none of the batch's acknowledgements, so an owner that ends the run at any of its
/// waits still holds every share of the batch, exactly as it handed it over.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "external Arrow access and the admitted expression executor own their generic \
                  effects"
    )
)]
pub(super) async fn execute_filter_map_plan(
    run: ProgramRun<'_>,
    operation: MessageErrorOperation,
    program: &CompiledProgramWithMaterializedInterest,
    batch: &RelayRecordBatch,
    side_inputs: &HashMap<String, RuntimeValue>,
) -> error_stack::Result<FilterMapExecution, PlannedGeneralError> {
    let lookup_columns = run
        .ack_timing
        .keep_alive_while_pending(
            batch,
            compute_lookup_hash_map_columns(
                run.executor,
                program,
                &FilterMapBatchInputs {
                    carrier: &batch.batch,
                    namespace_batches: &[],
                    keys: &batch.keys,
                    side_inputs,
                    ingest_metadata: None,
                },
                run.now,
                None,
            ),
        )
        .await
        .change_context(PlannedGeneralError::PrepareLookups { operation })?;
    let uninitialized = VmUninitializedInput {
        fields: program
            .compiled
            .input_schema
            .fields()
            .iter()
            .filter(|field| field.name().starts_with("output."))
            .map(|field| field.name().clone())
            .collect(),
    };
    let vm_batch = project_vm_input_batch(
        &program.compiled.input_schema,
        &VmInputProjectionSources {
            carrier: &batch.batch,
            namespace_batches: &[],
            strict_namespaces: &[],
            keys: &batch.keys,
            side_inputs,
            ingest_metadata: None,
            lookup_columns: &lookup_columns,
            uninitialized: Some(&uninitialized),
        },
        None,
    )
    .change_context(PlannedGeneralError::PrepareInput { operation })?;
    let result = run
        .ack_timing
        .keep_alive_while_pending(
            batch,
            execute_program_with_selection_in_context(
                run.executor,
                &program.compiled,
                &vm_batch,
                &VmExecutionContext {
                    now: run.now,
                    injector: None,
                },
            ),
        )
        .await
        .change_context(PlannedGeneralError::Execute { operation })?;
    Ok(FilterMapExecution { result })
}

/// Who settles a filter-map program's decision for a batch, and with which inputs.
pub(super) struct FilterMapSettlement<'a> {
    pub(super) now: Timestamp,
    pub(super) processor_kind: &'a str,
    pub(super) processor: ModelName,
    pub(super) operation: MessageErrorOperation,
    pub(super) program: &'a CompiledProgramWithMaterializedInterest,
    pub(super) side_inputs: &'a HashMap<String, RuntimeValue>,
}

/// Resolves what `execution` decided for `batch`: acknowledges the rows its program dropped, and
/// splits the rest into the batch of the rows it kept and the message errors of the rows it
/// rejected, each holding its row's acknowledgement.
pub(super) fn settle_filter_map_plan(
    settlement: FilterMapSettlement<'_>,
    mut batch: RelayRecordBatch,
    execution: FilterMapExecution,
) -> Result<FilterMapPlan, PlannedGeneralFailure> {
    let FilterMapSettlement {
        now,
        processor_kind,
        processor,
        operation,
        program,
        side_inputs,
    } = settlement;
    let FilterMapExecution { result } = execution;
    let program_name = ProgramName::of(&operation);
    let key = batch.key.clone();
    let keys = batch.keys.clone();
    let metadata = batch.metadata.clone();
    let mut acks = std::mem::take(&mut batch.acks);
    let state_snapshot = relay_state_snapshot_from_side_inputs(side_inputs);

    acknowledge_dropped_rows(&result.selected_rows, &acks);

    let invalid_outputs = InvalidOutputRows::new(&result.batch);
    let mut success_output_rows = Vec::new();
    let mut success_input_rows = Vec::new();
    let mut message_errors = Vec::new();
    for (output_row, input_row) in result.selected_rows.iter().enumerate() {
        if let Some(side_error) = result.batch.errors().row(output_row).first() {
            let partial_output = if program.captures_partial_output() {
                Some(vm_partial_output_row_to_runtime_batch(
                    &result.batch,
                    output_row,
                ))
            } else {
                None
            };
            let partial_output_failure = partial_output
                .as_ref()
                .and_then(|partial_output| partial_output.as_ref().err());
            let reason = format!(
                "{} '{}' {} side error {}: {} at {}",
                processor_kind,
                processor.as_str(),
                program_name,
                side_error.code().as_str(),
                side_error.reason,
                side_error.span
            );
            let reason = if let Some(partial_output_failure) = partial_output_failure {
                format!("{reason}; failed to capture partial output: {partial_output_failure}")
            } else {
                reason
            };
            let record = match batch.runtime_row(input_row) {
                Ok(record) => record,
                Err(error) => {
                    let error = error.change_context(PlannedGeneralError::MaterializeErrorInput {
                        operation,
                        row: input_row,
                    });
                    return Err(PlannedGeneralFailure::new(error, acks));
                }
            };
            message_errors.push(planned_message_error(
                RelayMessage {
                    key: keys[input_row].clone(),
                    record,
                    acks: acks
                        .take_row(input_row)
                        .verified(SELECTED_ROW_IS_IN_ITS_BATCH),
                },
                program.structured_side_error(now, reason, side_error.span, operation),
                partial_output.and_then(Result::ok),
                state_snapshot.clone(),
                now,
            ));
            continue;
        }
        let invalid_fields = invalid_outputs.fields(output_row);
        if !invalid_fields.is_empty() {
            let record = match batch.runtime_row(input_row) {
                Ok(record) => record,
                Err(error) => {
                    let error = error.change_context(PlannedGeneralError::MaterializeErrorInput {
                        operation,
                        row: input_row,
                    });
                    return Err(PlannedGeneralFailure::new(error, acks));
                }
            };
            message_errors.push(planned_message_error(
                RelayMessage {
                    key: keys[input_row].clone(),
                    record,
                    acks: acks
                        .take_row(input_row)
                        .verified(SELECTED_ROW_IS_IN_ITS_BATCH),
                },
                raised_message_error(
                    now,
                    MessageErrorClass::EVALUATION,
                    format!(
                        "{} '{}' failed to materialize {} output row: {}",
                        processor_kind,
                        processor.as_str(),
                        program_name,
                        "required output fields are uninitialized or null"
                    ),
                    operation,
                    None,
                    invalid_fields,
                ),
                None,
                state_snapshot.clone(),
                now,
            ));
            continue;
        }
        success_output_rows.push(output_row);
        success_input_rows.push(input_row);
    }

    let batch = if success_output_rows.is_empty() {
        None
    } else {
        let output_batch = match vm_typed_batch_selected_rows_to_runtime_batch(
            &result.batch,
            &success_output_rows,
        ) {
            Ok(output_batch) => output_batch,
            Err(error) => {
                let error =
                    error.change_context(PlannedGeneralError::MaterializeOutput { operation });
                return Err(PlannedGeneralFailure::new(error, acks));
            }
        };
        let output_metadata = metadata.take(&success_input_rows).verified(
            "the program selects rows of this batch, whose metadata has one entry for every row",
        );
        let output_acks = acks.take_rows(&success_input_rows);
        let error_acks = output_acks.clone();
        match RelayRecordBatch::from_filtered_parts(key, output_batch, output_metadata, output_acks)
        {
            Ok(output) => Some(output),
            Err(error) => {
                let error =
                    error.change_context(PlannedGeneralError::BuildOutputBatch { operation });
                return Err(PlannedGeneralFailure::new(error, error_acks));
            }
        }
    };

    Ok(FilterMapPlan {
        batch,
        message_errors,
    })
}

/// Acknowledges every row of `acks` that the program's `WHERE` dropped. The kept rows are set in
/// a bitmap directly from the selection, so the dropped rows are its clear bits, and a selection
/// of every row drops none.
fn acknowledge_dropped_rows(selection: &nervix_vm::RowSelection, acks: &[AckSet]) {
    let nervix_vm::RowSelection::Selected(rows) = selection else {
        return;
    };
    let mut kept = BooleanBufferBuilder::new(acks.len());
    kept.append_n(acks.len(), false);
    for &row in rows {
        // A row outside the batch holds no ACK here to keep.
        if row < acks.len() {
            kept.set_bit(row, true);
        }
    }
    let dropped = !&kept.finish();
    for row in dropped.set_indices() {
        acks[row].ack_success();
    }
}

/// What an emitter's route built of the rows it kept, and the errors of the rows it rejected.
pub(super) struct EmitterFilterMapPlan {
    pub(super) batch: Option<RelayRecordBatch>,
    pub(super) headers: Option<Vec<EmitterHeaders>>,
    pub(super) source_rows: Vec<usize>,
    pub(super) message_errors: Vec<PlannedMessageError>,
}

/// Runs an emitter's route over `input`, which it only borrows. It resolves none of the batch's
/// acknowledgements, so an emitter whose drop ends the run at any of its waits still holds every
/// share of the batch.
pub(super) async fn execute_emitter_filter_map(
    run: ProgramRun<'_>,
    program: &CompiledEmitterFilterMapProgram,
    input: &RelayRecordBatch,
    side_inputs: &HashMap<String, RuntimeValue>,
) -> PlannedGeneralResult<ExecutedFilterMap> {
    execute_filter_map_program_on_batch(
        run,
        &program.body,
        FilterMapBatchInputs {
            carrier: &input.batch,
            namespace_batches: &[],
            keys: &input.keys,
            side_inputs,
            ingest_metadata: None,
        },
        &input.acks,
        None,
    )
    .await
}

/// Resolves what an emitter's route decided for `input`: acknowledges the rows it dropped, and
/// splits the rest into the batch of the rows it kept and the message errors of the rows it
/// rejected, each holding its row's acknowledgement.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the VM iterator maps selected output rows to the admitted input batch"
    )
)]
pub(super) fn settle_emitter_filter_map(
    emitter: &EmitterName,
    program: &CompiledEmitterFilterMapProgram,
    mut input: RelayRecordBatch,
    body_result: ExecutedFilterMap,
    execution_now: Timestamp,
    side_inputs: &HashMap<String, RuntimeValue>,
) -> Result<EmitterFilterMapPlan, PlannedGeneralFailure> {
    let operation = MessageErrorOperation::Set;
    let mut acks = std::mem::take(&mut input.acks);
    let state_snapshot = relay_state_snapshot_from_side_inputs(side_inputs);

    acknowledge_dropped_rows(&body_result.selected_rows, &acks);

    let invalid_outputs = InvalidOutputRows::new(&body_result.batch);
    let mut successful_output_rows = Vec::new();
    let mut successful_input_rows = Vec::new();
    let mut headers = (!body_result.invocations.is_empty()).then(Vec::new);
    let mut message_errors = Vec::new();
    for (output_row, input_row) in body_result.selected_rows.iter().enumerate() {
        let source_record = || {
            input.runtime_row(input_row).map_err(|error| {
                PlannedGeneralFailure::new(
                    error.change_context(PlannedGeneralError::MaterializeErrorInput {
                        operation,
                        row: input_row,
                    }),
                    acks.clone(),
                )
            })
        };
        if let Some(side_error) = body_result.batch.errors().row(output_row).first() {
            let source_record = source_record()?;
            let partial_output = program
                .codec_route
                .then(|| captured_partial_output(&body_result.batch, output_row))
                .flatten();
            let reason = format!(
                "emitter '{}' FILTER-MAP side error {}: {} at {}",
                emitter.as_str(),
                side_error.code().as_str(),
                side_error.reason,
                side_error.span
            );
            message_errors.push(planned_message_error(
                RelayMessage {
                    key: input.keys[input_row].clone(),
                    record: source_record,
                    acks: acks
                        .take_row(input_row)
                        .verified(SELECTED_ROW_IS_IN_ITS_BATCH),
                },
                program.body.structured_side_error(
                    execution_now,
                    reason,
                    side_error.span,
                    if program.codec_route {
                        MessageErrorOperation::Set
                    } else {
                        MessageErrorOperation::Values
                    },
                ),
                partial_output,
                state_snapshot.clone(),
                execution_now,
            ));
            continue;
        }
        let message_headers = match emitter_headers_from_invocations(
            &body_result.invocations,
            output_row,
            program.header_writes,
        ) {
            Ok(headers) => headers,
            Err(error) => {
                let source_record = source_record()?;
                let partial_output = program
                    .codec_route
                    .then(|| captured_partial_output(&body_result.batch, output_row))
                    .flatten();
                message_errors.push(planned_message_error(
                    RelayMessage {
                        key: input.keys[input_row].clone(),
                        record: source_record,
                        acks: acks
                            .take_row(input_row)
                            .verified(SELECTED_ROW_IS_IN_ITS_BATCH),
                    },
                    raised_message_error(
                        execution_now,
                        MessageErrorClass::EVALUATION,
                        format!(
                            "emitter '{}' failed to materialize FILTER-MAP headers: {error:#}",
                            emitter.as_str(),
                        ),
                        MessageErrorOperation::Invoke,
                        None,
                        std::iter::empty(),
                    ),
                    partial_output,
                    state_snapshot.clone(),
                    execution_now,
                ));
                continue;
            }
        };
        let invalid_fields = invalid_outputs.fields(output_row);
        if !invalid_fields.is_empty() {
            let source_record = source_record()?;
            let partial_output = program
                .codec_route
                .then(|| captured_partial_output(&body_result.batch, output_row))
                .flatten();
            message_errors.push(planned_message_error(
                RelayMessage {
                    key: input.keys[input_row].clone(),
                    record: source_record,
                    acks: acks
                        .take_row(input_row)
                        .verified(SELECTED_ROW_IS_IN_ITS_BATCH),
                },
                raised_message_error(
                    execution_now,
                    MessageErrorClass::VALIDATION,
                    format!(
                        "emitter '{}' FILTER-MAP output row has uninitialized required fields",
                        emitter.as_str()
                    ),
                    if program.codec_route {
                        MessageErrorOperation::Finalize
                    } else {
                        MessageErrorOperation::Values
                    },
                    None,
                    invalid_fields,
                ),
                partial_output,
                state_snapshot.clone(),
                execution_now,
            ));
            continue;
        }
        successful_output_rows.push(output_row);
        successful_input_rows.push(input_row);
        if let Some(headers) = &mut headers {
            headers.push(message_headers);
        }
    }

    let batch = if successful_output_rows.is_empty() {
        None
    } else {
        let output_batch = match vm_typed_batch_selected_rows_to_runtime_batch(
            &body_result.batch,
            &successful_output_rows,
        ) {
            Ok(output_batch) => output_batch,
            Err(error) => {
                let error =
                    error.change_context(PlannedGeneralError::MaterializeOutput { operation });
                return Err(PlannedGeneralFailure::new(error, acks));
            }
        };
        let metadata = input.metadata.take(&successful_input_rows).verified(
            "the program selects rows of this batch, whose metadata has one entry for every row",
        );
        let output_acks = acks.take_rows(&successful_input_rows);
        let error_acks = output_acks.clone();
        match RelayRecordBatch::from_filtered_parts(
            input.key.clone(),
            output_batch,
            metadata,
            output_acks,
        ) {
            Ok(output) => Some(output),
            Err(error) => {
                let error =
                    error.change_context(PlannedGeneralError::BuildOutputBatch { operation });
                return Err(PlannedGeneralFailure::new(error, error_acks));
            }
        }
    };

    Ok(EmitterFilterMapPlan {
        batch,
        headers,
        source_rows: successful_input_rows,
        message_errors,
    })
}

pub(super) struct ExecutedFilterMap {
    pub(super) batch: VmTypedBatch,
    pub(super) selected_rows: nervix_vm::RowSelection,
    pub(super) invocations: Vec<nervix_vm::FunctionInvocation>,
}

pub(super) struct VmUninitializedInput {
    pub(super) fields: HashSet<String>,
}

impl VmUninitializedInput {
    pub(super) fn contains(&self, field: &arrow_schema::Field) -> bool {
        self.fields.contains(field.name())
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "external Arrow access and the admitted expression executor own their generic \
                  effects"
    )
)]
pub(super) async fn execute_prepared_filter_map(
    run: ProgramRun<'_>,
    program: &CompiledProgramWithMaterializedInterest,
    vm_batch: VmTypedBatch,
    acks: &[AckSet],
    injector: Option<Arc<Box<dyn VmFunctionInjector>>>,
) -> PlannedGeneralResult<ExecutedFilterMap> {
    let result = run
        .ack_timing
        .keep_alive_while_pending(
            acks,
            execute_program_with_selection_in_context(
                run.executor,
                &program.compiled,
                &vm_batch,
                &VmExecutionContext {
                    now: run.now,
                    injector,
                },
            ),
        )
        .await
        .change_context(PlannedGeneralError::Execute {
            operation: MessageErrorOperation::Set,
        })?;
    Ok(ExecutedFilterMap {
        batch: result.batch,
        selected_rows: result.selected_rows,
        invocations: result.invocations,
    })
}

pub(super) struct FilterMapBatchInputs<'a> {
    pub(super) carrier: &'a RuntimeRecordBatch,
    pub(super) namespace_batches: &'a [(&'a str, &'a RuntimeRecordBatch)],
    pub(super) keys: &'a [Option<BranchKey>],
    pub(super) side_inputs: &'a HashMap<String, RuntimeValue>,
    pub(super) ingest_metadata: Option<&'a IngestFilterMapMetadata>,
}

/// Runs `program` over the rows `inputs` names, keeping `acks`, the acknowledgements of those rows,
/// alive while it waits for a worker or for memory. It resolves none of them, whether it succeeds
/// or fails.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "external Arrow access and the admitted expression executor own their generic \
                  effects"
    )
)]
pub(super) async fn execute_filter_map_program_on_batch(
    run: ProgramRun<'_>,
    program: &CompiledProgramWithMaterializedInterest,
    inputs: FilterMapBatchInputs<'_>,
    acks: &[AckSet],
    mut shared: Option<&mut SharedBatchColumns>,
) -> PlannedGeneralResult<ExecutedFilterMap> {
    let operation = MessageErrorOperation::Set;
    let lookup_columns = run
        .ack_timing
        .keep_alive_while_pending(
            acks,
            compute_lookup_hash_map_columns(
                run.executor,
                program,
                &inputs,
                run.now,
                shared.as_mut().map(|shared| &mut shared.lookups),
            ),
        )
        .await
        .change_context(PlannedGeneralError::PrepareLookups { operation })?;
    let uninitialized_fields = match program.output_namespace_input {
        OutputNamespaceInput::Uninitialized => program
            .compiled
            .input_schema
            .fields()
            .iter()
            .filter(|field| field.name().starts_with("output."))
            .map(|field| field.name().clone())
            .collect::<HashSet<_>>(),
        OutputNamespaceInput::Finalized => HashSet::default(),
    };
    let uninitialized = (!uninitialized_fields.is_empty()).then_some(VmUninitializedInput {
        fields: uninitialized_fields,
    });
    let vm_batch = project_vm_input_batch(
        &program.compiled.input_schema,
        &VmInputProjectionSources {
            carrier: inputs.carrier,
            namespace_batches: inputs.namespace_batches,
            strict_namespaces: &[],
            keys: inputs.keys,
            side_inputs: inputs.side_inputs,
            ingest_metadata: inputs.ingest_metadata,
            lookup_columns: &lookup_columns,
            uninitialized: uninitialized.as_ref(),
        },
        shared.as_mut().map(|shared| &mut shared.inputs),
    )
    .change_context(PlannedGeneralError::PrepareInput { operation })?;
    execute_prepared_filter_map(
        ProgramRun {
            executor: run.executor,
            now: run.now,
            ack_timing: run.ack_timing,
        },
        program,
        vm_batch,
        acks,
        inputs.ingest_metadata.map(|metadata| {
            IngestHeaderFunctionInjector::from_metadata(
                Some(metadata),
                inputs.carrier.batch().num_rows(),
            )
        }),
    )
    .await
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "external Arrow access and the admitted expression executor own their generic \
                  effects"
    )
)]
pub(super) async fn evaluate_parametrization_program(
    run: ProgramRun<'_>,
    program: &CompiledParametrizationProgram,
    input: &RuntimeRecordBatch,
    output: &RuntimeRecordBatch,
    keys: &[Option<BranchKey>],
    side_inputs: &HashMap<String, RuntimeValue>,
    external_partitions: Option<&[nervix_models::InheritedPartitionOrigin]>,
) -> PlannedGeneralResult<Vec<Result<BranchKey, ParametrizationRowError>>> {
    let operation = MessageErrorOperation::Parametrization;
    let row_count = output.batch().num_rows();
    let input_rows = input.batch().num_rows();
    if input_rows != row_count {
        return Err(Report::new(PlannedGeneralError::SidecarRowCount {
            operation,
            sidecar: PlannedSidecar::Input,
            expected: row_count,
            found: input_rows,
        }));
    }
    if keys.len() != row_count {
        return Err(Report::new(PlannedGeneralError::SidecarRowCount {
            operation,
            sidecar: PlannedSidecar::BranchKeys,
            expected: row_count,
            found: keys.len(),
        }));
    }
    if let Some(partitions) = external_partitions
        && partitions.len() != row_count
    {
        return Err(Report::new(PlannedGeneralError::SidecarRowCount {
            operation,
            sidecar: PlannedSidecar::BranchKeys,
            expected: row_count,
            found: partitions.len(),
        }));
    }
    let namespace_batches = [("input", input), ("output", output), ("message", output)];
    let lookup_columns = compute_lookup_hash_map_columns(
        run.executor,
        &program.program,
        &FilterMapBatchInputs {
            carrier: output,
            namespace_batches: &namespace_batches,
            keys,
            side_inputs,
            ingest_metadata: None,
        },
        run.now,
        None,
    )
    .await
    .change_context(PlannedGeneralError::PrepareLookups { operation })?;
    let uninitialized = VmUninitializedInput {
        fields: program
            .program
            .compiled
            .input_schema
            .fields()
            .iter()
            .filter(|field| field.name().starts_with("branch."))
            .map(|field| field.name().clone())
            .collect(),
    };
    let vm_input = project_vm_input_batch(
        &program.program.compiled.input_schema,
        &VmInputProjectionSources {
            carrier: output,
            namespace_batches: &namespace_batches,
            strict_namespaces: &["input", "output", "message"],
            keys,
            side_inputs,
            ingest_metadata: None,
            lookup_columns: &lookup_columns,
            uninitialized: Some(&uninitialized),
        },
        None,
    )
    .change_context(PlannedGeneralError::PrepareInput { operation })?;
    let result = execute_program_with_selection_in_context(
        run.executor,
        &program.program.compiled,
        &vm_input,
        &VmExecutionContext {
            now: run.now,
            injector: None,
        },
    )
    .await
    .change_context(PlannedGeneralError::Execute { operation })?;
    let columns = BranchKeyColumns::of(&result.batch)?;
    // A row the program did not select keeps this outcome. A failed row holds a typed value rather
    // than a report or a message, which only its reporting builds.
    let mut outcomes = vec![Err(ParametrizationRowError::NotSelected); row_count];
    for (output_row, input_row) in result.selected_rows.iter().enumerate() {
        let Some(outcome) = outcomes.get_mut(input_row) else {
            return Err(Report::new(PlannedGeneralError::SelectedRowOutOfBounds {
                operation,
                row: input_row,
                rows: row_count,
            }));
        };
        if let Some(error) = result.batch.errors().row(output_row).first() {
            *outcome = Err(ParametrizationRowError::Assignment(error.clone()));
            continue;
        }
        *outcome = Ok(columns.key(
            output_row,
            external_partitions.map(|partitions| partitions[input_row]),
        )?);
    }
    Ok(outcomes)
}

/// Why parametrization gave one row no branch key.
///
/// Every failed row keeps this typed value, and its text is formatted only where the row's failure
/// is reported, so a batch whose rows fail builds no report or message for any of them.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(outcome, reason = "a failed row reaches its route's error arms")
)]
pub(super) enum ParametrizationRowError {
    #[error("parametrization VM did not preserve the input row")]
    NotSelected,
    #[error("parametrization failed with {}: {} at {}", .0.code().as_str(), .0.reason, .0.span)]
    Assignment(nervix_vm::SideError),
}

impl ParametrizationRowError {
    /// Builds the error record for a reingestor route from the failing assignment's compiled site.
    pub(super) fn reingestor_message_error(
        &self,
        program: &CompiledParametrizationProgram,
        execution_now: Timestamp,
    ) -> RaisedMessageError {
        let operation = MessageErrorOperation::Parametrization;
        let message = self.to_string();
        match self {
            Self::Assignment(error) => {
                program
                    .program
                    .structured_side_error(execution_now, message, error.span, operation)
            }
            Self::NotSelected => raised_message_error(
                execution_now,
                MessageErrorClass::EVALUATION,
                message,
                operation,
                None,
                std::iter::empty(),
            ),
        }
    }
}

/// The fields a parametrization program wrote, read once for its whole batch: each field's name,
/// the type its values are read as, and its column.
struct BranchKeyColumns {
    fields: Vec<BranchKeyColumn>,
}

struct BranchKeyColumn {
    name: FieldName,
    value_type: ParseAsType,
    values: ArrayRef,
}

impl BranchKeyColumns {
    fn of(batch: &VmTypedBatch) -> PlannedGeneralResult<Self> {
        let schema_fields = batch.schema().fields();
        let mut fields = Vec::with_capacity(schema_fields.len());
        for (index, field) in schema_fields.iter().enumerate() {
            let name = FieldName::parse(field.name()).change_context_lazy(|| {
                PlannedGeneralError::BranchFieldName {
                    field: field.name().clone(),
                }
            })?;
            let value_type =
                parse_as_type_from_arrow(field.data_type()).change_context_lazy(|| {
                    PlannedGeneralError::BranchFieldType {
                        field: name.clone(),
                    }
                })?;
            fields.push(BranchKeyColumn {
                name,
                value_type,
                values: batch.column(index).to_array_ref(),
            });
        }
        Ok(Self { fields })
    }

    /// The branch key output row `row` wrote.
    fn key(
        &self,
        row: usize,
        partition: Option<nervix_models::InheritedPartitionOrigin>,
    ) -> PlannedGeneralResult<BranchKey> {
        let mut values = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            let value = runtime_value_from_arrow_array(
                field.values.as_ref(),
                &field.value_type,
                false,
                row,
                field.name.as_str(),
            )
            .change_context_lazy(|| PlannedGeneralError::BranchFieldValue {
                field: field.name.clone(),
            })?;
            let Some(value) = value else {
                return Err(Report::new(PlannedGeneralError::BranchFieldNull {
                    field: field.name.clone(),
                }));
            };
            values.push((field.name.clone(), value));
        }
        // A parametrization program writes a schema with at least one field. A key without
        // fields is a defect of the whole program.
        match partition {
            Some(partition) => BranchKey::from_inherited_fields(values, partition),
            None => BranchKey::from_fields(values),
        }
        .change_context(PlannedGeneralError::BranchKey)
    }
}

/// Why one row's `write_header` invocations give it no headers. Its emitter rejects that row with
/// a message error naming the reason.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(super) enum EmitterHeaderError {
    #[error("unsupported invocation '{}'", .function.as_str())]
    UnsupportedInvocation { function: FunctionName },
    #[error("write_header arguments must be a STRING name and a value of a declared type")]
    ArgumentTypes,
    #[error("write_header result does not contain output row {row}")]
    MissingRow { row: usize },
    #[error("write_header arguments cannot be NULL")]
    NullArgument,
}

/// The headers one output row's `write_header` invocations write, in the form `values` declares:
/// text, or values of the declared types. An emitter whose entity declares no header model makes
/// no invocation, so its rows have no headers.
pub(super) fn emitter_headers_from_invocations(
    invocations: &[nervix_vm::FunctionInvocation],
    row: usize,
    values: Option<HeaderValues>,
) -> error_stack::Result<EmitterHeaders, EmitterHeaderError> {
    match values {
        Some(HeaderValues::Typed(_)) => typed_emitter_headers(invocations, row),
        Some(HeaderValues::Text) | None => text_emitter_headers(invocations, row),
    }
}

/// The name one `write_header` invocation writes for `row`, and the column of the values it
/// writes, checked to be a `write_header` call that holds the row under a non-null name.
fn header_write_arguments(
    invocation: &nervix_vm::FunctionInvocation,
    row: usize,
) -> error_stack::Result<(&str, &VmTypedArray), EmitterHeaderError> {
    if invocation.function != FunctionName::WriteHeader {
        return Err(Report::new(EmitterHeaderError::UnsupportedInvocation {
            function: invocation.function.clone(),
        }));
    }
    let [VmTypedArray::Utf8(names), values] = invocation.arguments.as_slice() else {
        return Err(Report::new(EmitterHeaderError::ArgumentTypes));
    };
    if row >= names.len() || row >= values.len() {
        return Err(Report::new(EmitterHeaderError::MissingRow { row }));
    }
    if names.is_null(row) {
        return Err(Report::new(EmitterHeaderError::NullArgument));
    }
    Ok((names.value(row), values))
}

fn text_emitter_headers(
    invocations: &[nervix_vm::FunctionInvocation],
    row: usize,
) -> error_stack::Result<EmitterHeaders, EmitterHeaderError> {
    let mut headers = Vec::with_capacity(invocations.len());
    for invocation in invocations {
        let (name, values) = header_write_arguments(invocation, row)?;
        let VmTypedArray::Utf8(values) = values else {
            return Err(Report::new(EmitterHeaderError::ArgumentTypes));
        };
        if values.is_null(row) {
            return Err(Report::new(EmitterHeaderError::NullArgument));
        }
        headers.push((name.to_string(), values.value(row).to_string()));
    }
    Ok(EmitterHeaders::Text(headers))
}

fn typed_emitter_headers(
    invocations: &[nervix_vm::FunctionInvocation],
    row: usize,
) -> error_stack::Result<EmitterHeaders, EmitterHeaderError> {
    // The value a column holds for the row, which the compiled program holds non-null.
    macro_rules! non_null {
        ($values:expr) => {{
            if $values.is_null(row) {
                return Err(Report::new(EmitterHeaderError::NullArgument));
            }
            $values.value(row)
        }};
    }
    let mut headers = Vec::with_capacity(invocations.len());
    for invocation in invocations {
        let (name, values) = header_write_arguments(invocation, row)?;
        let value = match values {
            VmTypedArray::Utf8(values) => PropertyValue::String(non_null!(values).to_string()),
            VmTypedArray::UInt8(values) => PropertyValue::U8(non_null!(values)),
            VmTypedArray::Int8(values) => PropertyValue::I8(non_null!(values)),
            VmTypedArray::UInt16(values) => PropertyValue::U16(non_null!(values)),
            VmTypedArray::Int16(values) => PropertyValue::I16(non_null!(values)),
            VmTypedArray::UInt32(values) => PropertyValue::U32(non_null!(values)),
            VmTypedArray::Int32(values) => PropertyValue::I32(non_null!(values)),
            VmTypedArray::UInt64(values) => PropertyValue::U64(non_null!(values)),
            VmTypedArray::Int64(values) => PropertyValue::I64(non_null!(values)),
            VmTypedArray::Boolean(values) => PropertyValue::Bool(non_null!(values)),
            VmTypedArray::Binary(values) => PropertyValue::Bytes(non_null!(values).to_vec()),
            VmTypedArray::Datetime(values) => {
                PropertyValue::Datetime(Timestamp::from_unix_nanos(non_null!(values)))
            }
            // The registry refuses a header write of any of these types before the commit.
            VmTypedArray::Float32(_)
            | VmTypedArray::Float64(_)
            | VmTypedArray::Duration(_)
            | VmTypedArray::Decimal128(_)
            | VmTypedArray::Decimal256(_)
            | VmTypedArray::Generic(_)
            | VmTypedArray::Uninitialized { .. } => {
                return Err(Report::new(EmitterHeaderError::ArgumentTypes));
            }
        };
        headers.push(TypedRecordHeader {
            name: name.to_string(),
            value,
        });
    }
    Ok(EmitterHeaders::Typed(headers))
}

macro_rules! append_filter_map_numeric_list_value {
    ($builder:expr, $value:expr, $field:expr, $pattern:path) => {{
        match $value {
            $pattern(value) => {
                $builder.append_value(*value);
                Ok(())
            }
            value => Err(Report::new(RuntimeSchemaError::RuntimeValueTypeMismatch {
                location: RuntimeValueLocation::VmInputField {
                    field: $field.name().clone(),
                    elements: Vec::new(),
                },
                expected: parse_as_type_from_arrow($field.data_type())?,
                found: value.kind(),
            })),
        }
    }};
}

macro_rules! define_filter_map_numeric_list_appender {
    ($fn_name:ident, $builder:ty, $pattern:path) => {
        fn $fn_name(
            builder: &mut $builder,
            value: &RuntimeValue,
            field: &arrow_schema::Field,
        ) -> error_stack::Result<(), RuntimeSchemaError> {
            append_filter_map_numeric_list_value!(builder, value, field, $pattern)
        }
    };
}

define_filter_map_numeric_list_appender!(append_filter_map_u8, UInt8Builder, RuntimeValue::U8);

define_filter_map_numeric_list_appender!(append_filter_map_i8, Int8Builder, RuntimeValue::I8);

define_filter_map_numeric_list_appender!(append_filter_map_u16, UInt16Builder, RuntimeValue::U16);

define_filter_map_numeric_list_appender!(append_filter_map_i16, Int16Builder, RuntimeValue::I16);

define_filter_map_numeric_list_appender!(append_filter_map_u32, UInt32Builder, RuntimeValue::U32);

define_filter_map_numeric_list_appender!(append_filter_map_i32, Int32Builder, RuntimeValue::I32);

define_filter_map_numeric_list_appender!(append_filter_map_u64, UInt64Builder, RuntimeValue::U64);

define_filter_map_numeric_list_appender!(append_filter_map_i64, Int64Builder, RuntimeValue::I64);

pub(super) fn append_filter_map_f32(
    builder: &mut Float32Builder,
    value: &RuntimeValue,
    field: &arrow_schema::Field,
) -> error_stack::Result<(), RuntimeSchemaError> {
    match value {
        RuntimeValue::F32(value) => {
            builder.append_value(value.into_inner());
            Ok(())
        }
        value => Err(Report::new(RuntimeSchemaError::RuntimeValueTypeMismatch {
            location: RuntimeValueLocation::VmInputField {
                field: field.name().clone(),
                elements: Vec::new(),
            },
            expected: parse_as_type_from_arrow(field.data_type())?,
            found: value.kind(),
        })),
    }
}

pub(super) fn append_filter_map_f64(
    builder: &mut Float64Builder,
    value: &RuntimeValue,
    field: &arrow_schema::Field,
) -> error_stack::Result<(), RuntimeSchemaError> {
    match value {
        RuntimeValue::F64(value) => {
            builder.append_value(value.into_inner());
            Ok(())
        }
        value => Err(Report::new(RuntimeSchemaError::RuntimeValueTypeMismatch {
            location: RuntimeValueLocation::VmInputField {
                field: field.name().clone(),
                elements: Vec::new(),
            },
            expected: parse_as_type_from_arrow(field.data_type())?,
            found: value.kind(),
        })),
    }
}

pub(super) fn append_filter_map_bool(
    builder: &mut BooleanBuilder,
    value: &RuntimeValue,
    field: &arrow_schema::Field,
) -> error_stack::Result<(), RuntimeSchemaError> {
    match value {
        RuntimeValue::Bool(value) => {
            builder.append_value(*value);
            Ok(())
        }
        value => Err(Report::new(RuntimeSchemaError::RuntimeValueTypeMismatch {
            location: RuntimeValueLocation::VmInputField {
                field: field.name().clone(),
                elements: Vec::new(),
            },
            expected: parse_as_type_from_arrow(field.data_type())?,
            found: value.kind(),
        })),
    }
}

pub(super) fn append_filter_map_string(
    builder: &mut StringBuilder,
    value: &RuntimeValue,
    field: &arrow_schema::Field,
) -> error_stack::Result<(), RuntimeSchemaError> {
    match value {
        RuntimeValue::String(value) => {
            builder.append_value(value);
            Ok(())
        }
        RuntimeValue::Datetime(value) => {
            builder.append_value(value.to_rfc3339());
            Ok(())
        }
        value => Err(Report::new(RuntimeSchemaError::RuntimeValueTypeMismatch {
            location: RuntimeValueLocation::VmInputField {
                field: field.name().clone(),
                elements: Vec::new(),
            },
            expected: parse_as_type_from_arrow(field.data_type())?,
            found: value.kind(),
        })),
    }
}

pub(super) fn append_filter_map_datetime(
    builder: &mut TimestampNanosecondBuilder,
    value: &RuntimeValue,
    field: &arrow_schema::Field,
) -> error_stack::Result<(), RuntimeSchemaError> {
    match value {
        RuntimeValue::Datetime(value) => match value.timestamp_nanos_opt() {
            Some(value) => {
                builder.append_value(value);
                Ok(())
            }
            None => Err(Report::new(RuntimeSchemaError::RuntimeValueOutOfRange {
                location: RuntimeValueLocation::VmInputField {
                    field: field.name().clone(),
                    elements: Vec::new(),
                },
                expected: ParseAsType::Datetime,
            })),
        },
        value => Err(Report::new(RuntimeSchemaError::RuntimeValueTypeMismatch {
            location: RuntimeValueLocation::VmInputField {
                field: field.name().clone(),
                elements: Vec::new(),
            },
            expected: ParseAsType::Datetime,
            found: value.kind(),
        })),
    }
}

pub(super) fn append_filter_map_duration(
    builder: &mut DurationNanosecondBuilder,
    value: &RuntimeValue,
    field: &arrow_schema::Field,
) -> error_stack::Result<(), RuntimeSchemaError> {
    match value {
        RuntimeValue::Duration(value) => {
            builder.append_value(value.nanoseconds());
            Ok(())
        }
        value => Err(Report::new(RuntimeSchemaError::RuntimeValueTypeMismatch {
            location: RuntimeValueLocation::VmInputField {
                field: field.name().clone(),
                elements: Vec::new(),
            },
            expected: ParseAsType::Duration,
            found: value.kind(),
        })),
    }
}

/// Appends a decimal to a decimal column of `data_type`, refusing a value of other digits, which
/// is no value of the column's type.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "external Arrow builders own their generic data access effects, and `unscaled` \
                  only reads the value's unscaled integer"
    )
)]
fn append_filter_map_decimal<B>(
    builder: &mut dyn ArrayBuilder,
    data_type: &ArrowDataType,
    value: Option<&RuntimeValue>,
    field: &arrow_schema::Field,
    unscaled: impl FnOnce(&DecimalValue) -> Option<B::Native>,
) -> error_stack::Result<(), RuntimeSchemaError>
where
    B: arrow_array::types::DecimalType,
{
    let builder = builder
        .as_any_mut()
        .downcast_mut::<arrow_array::builder::PrimitiveBuilder<B>>()
        .ok_or_else(|| {
            Report::new(RuntimeSchemaError::ArrowBuilderTypeMismatch {
                field: field.name().clone(),
                expected: data_type.clone(),
            })
        })?;
    let location = || RuntimeValueLocation::VmInputField {
        field: field.name().clone(),
        elements: Vec::new(),
    };
    let Some(expected) = DecimalType::of_arrow(data_type) else {
        return Err(Report::new(RuntimeSchemaError::UnsupportedArrowType {
            data_type: data_type.clone(),
        }));
    };
    match value {
        None => {
            builder.append_null();
            Ok(())
        }
        Some(RuntimeValue::Decimal(value)) if DecimalType::from(value.digits()) == expected => {
            match unscaled(value) {
                Some(unscaled) => {
                    builder.append_value(unscaled);
                    Ok(())
                }
                None => Err(Report::new(RuntimeSchemaError::RuntimeValueOutOfRange {
                    location: location(),
                    expected: ParseAsType::Decimal(expected),
                })),
            }
        }
        Some(value) => Err(Report::new(RuntimeSchemaError::RuntimeValueTypeMismatch {
            location: location(),
            expected: ParseAsType::Decimal(expected),
            found: value.kind(),
        })),
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "external Arrow access and the admitted expression executor own their generic \
                  effects"
    )
)]
pub(super) fn append_filter_map_nested_value(
    builder: &mut dyn ArrayBuilder,
    data_type: &ArrowDataType,
    value: Option<&RuntimeValue>,
    field: &arrow_schema::Field,
) -> error_stack::Result<(), RuntimeSchemaError> {
    macro_rules! append_primitive {
        ($builder:ty, $append:ident) => {{
            let builder = builder
                .as_any_mut()
                .downcast_mut::<$builder>()
                .ok_or_else(|| {
                    Report::new(RuntimeSchemaError::ArrowBuilderTypeMismatch {
                        field: field.name().clone(),
                        expected: data_type.clone(),
                    })
                })?;
            if let Some(value) = value {
                $append(builder, value, field)?;
            } else {
                builder.append_null();
            }
            Ok(())
        }};
    }

    match data_type {
        ArrowDataType::UInt8 => append_primitive!(UInt8Builder, append_filter_map_u8),
        ArrowDataType::Int8 => append_primitive!(Int8Builder, append_filter_map_i8),
        ArrowDataType::UInt16 => append_primitive!(UInt16Builder, append_filter_map_u16),
        ArrowDataType::Int16 => append_primitive!(Int16Builder, append_filter_map_i16),
        ArrowDataType::UInt32 => append_primitive!(UInt32Builder, append_filter_map_u32),
        ArrowDataType::Int32 => append_primitive!(Int32Builder, append_filter_map_i32),
        ArrowDataType::UInt64 => append_primitive!(UInt64Builder, append_filter_map_u64),
        ArrowDataType::Int64 => append_primitive!(Int64Builder, append_filter_map_i64),
        ArrowDataType::Float32 => append_primitive!(Float32Builder, append_filter_map_f32),
        ArrowDataType::Float64 => append_primitive!(Float64Builder, append_filter_map_f64),
        ArrowDataType::Boolean => append_primitive!(BooleanBuilder, append_filter_map_bool),
        ArrowDataType::Utf8 => append_primitive!(StringBuilder, append_filter_map_string),
        ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, Some(tz))
            if tz.as_ref() == "+00:00" || tz.as_ref() == "UTC" =>
        {
            append_primitive!(TimestampNanosecondBuilder, append_filter_map_datetime)
        }
        ArrowDataType::Duration(arrow_schema::TimeUnit::Nanosecond) => {
            append_primitive!(DurationNanosecondBuilder, append_filter_map_duration)
        }
        ArrowDataType::Decimal128(_, _) => append_filter_map_decimal::<
            arrow_array::types::Decimal128Type,
        >(builder, data_type, value, field, |value| {
            value.unscaled_i128()
        }),
        ArrowDataType::Decimal256(_, _) => append_filter_map_decimal::<
            arrow_array::types::Decimal256Type,
        >(builder, data_type, value, field, |value| {
            Some(value.unscaled())
        }),
        ArrowDataType::List(element) => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<ListBuilder<Box<dyn ArrayBuilder>>>()
                .ok_or_else(|| {
                    Report::new(RuntimeSchemaError::ArrowBuilderTypeMismatch {
                        field: field.name().clone(),
                        expected: data_type.clone(),
                    })
                })?;
            let values = match value {
                Some(RuntimeValue::Vec(values)) => Some(values),
                None => None,
                Some(value) => {
                    return Err(Report::new(RuntimeSchemaError::RuntimeValueTypeMismatch {
                        location: RuntimeValueLocation::VmInputField {
                            field: field.name().clone(),
                            elements: Vec::new(),
                        },
                        expected: parse_as_type_from_arrow(data_type)?,
                        found: value.kind(),
                    }));
                }
            };
            if let Some(values) = values {
                for value in values {
                    append_filter_map_nested_value(
                        builder.values().as_mut(),
                        element.data_type(),
                        Some(value),
                        field,
                    )?;
                }
            }
            builder.append(values.is_some());
            Ok(())
        }
        ArrowDataType::FixedSizeList(element, len) => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<FixedSizeListBuilder<Box<dyn ArrayBuilder>>>()
                .ok_or_else(|| {
                    Report::new(RuntimeSchemaError::ArrowBuilderTypeMismatch {
                        field: field.name().clone(),
                        expected: data_type.clone(),
                    })
                })?;
            let expected_length =
                std::num::NonZeroU32::new(u32::try_from(*len).map_err(|_| {
                    Report::new(RuntimeSchemaError::EmptyFixedSizeList { len: *len })
                })?)
                .ok_or_else(|| Report::new(RuntimeSchemaError::EmptyFixedSizeList { len: *len }))?;
            let expected = usize::try_from(expected_length.get()).assured(
                "the fixed-size Arrow list length is a u32 and fits every supported usize",
            );
            let values = match value {
                Some(RuntimeValue::Array(values)) if values.len() == expected => Some(values),
                Some(RuntimeValue::Array(values)) => {
                    return Err(Report::new(
                        RuntimeSchemaError::RuntimeArrayLengthMismatch {
                            location: RuntimeValueLocation::VmInputField {
                                field: field.name().clone(),
                                elements: Vec::new(),
                            },
                            expected: expected_length,
                            found: values.len(),
                        },
                    ));
                }
                None => None,
                Some(value) => {
                    return Err(Report::new(RuntimeSchemaError::RuntimeValueTypeMismatch {
                        location: RuntimeValueLocation::VmInputField {
                            field: field.name().clone(),
                            elements: Vec::new(),
                        },
                        expected: parse_as_type_from_arrow(data_type)?,
                        found: value.kind(),
                    }));
                }
            };
            for index in 0..expected {
                append_filter_map_nested_value(
                    builder.values().as_mut(),
                    element.data_type(),
                    values.map(|values| &values[index]),
                    field,
                )?;
            }
            builder.append(values.is_some());
            Ok(())
        }
        data_type => Err(Report::new(RuntimeSchemaError::UnsupportedArrowType {
            data_type: data_type.clone(),
        })),
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "filter_map_tests.rs"]
mod tests;
