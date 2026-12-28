//! Branch-local correlator execution.
//!
//! Layer: data plane.
//! - **Owns.** Correlator program compilation, paired-input evaluation and output construction.
//! - **Depends on.** Validated correlator plans, Arrow batches and bound domain execution time.
//! - **Must not know.** Plexus parsing, placement decisions or connector transports.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use arrow_buffer::BooleanBufferBuilder;
use error_stack::{Report, ResultExt as _};

use super::*;

mod keys;
mod waiting;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "correlator/keys_tests.rs"]
mod keys_tests;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "correlator/waiting_tests.rs"]
mod waiting_tests;

pub(super) use keys::{
    ArrivingKeys, CorrelationKeyValue, compile_correlator_key_programs, correlator_arriving_keys,
};
pub(super) use nervix_models::CorrelatorSide;

/// Every way building a correlator's matched batch fails once its pairs are chosen.
#[derive(Debug, thiserror::Error)]
pub(super) enum CorrelatorError {
    #[error("cannot batch zero correlator matches")]
    NoMatches,
    #[error("correlator match cannot combine {left} with {right}")]
    MixedBranchKeys {
        left: BranchScope,
        right: BranchScope,
    },
    #[error("failed to batch correlator {side:?} rows")]
    SideRows { side: CorrelatorSide },
    #[error("correlator materialized input '{field}' has conflicting Arrow fields")]
    ConflictingMaterializedField { field: String },
    #[error("correlator output row {row} is outside {rows} metadata rows")]
    MetadataRowOutOfRange { row: usize, rows: usize },
    #[error("correlator output row {row} is outside {keys} branch keys")]
    BranchKeyRowOutOfRange { row: usize, keys: usize },
    #[error("failed to build correlator output row {row}")]
    OutputRow { row: usize },
    #[error(
        "correlator input has {left} left rows, {right} right rows, and {materialized} \
         materialized-state rows"
    )]
    InputRowCount {
        left: usize,
        right: usize,
        materialized: usize,
    },
    #[error("failed to build correlator materialized input column '{field}'")]
    MaterializedColumn { field: String },
    #[error("failed to build the correlator input batch")]
    InputBatch,
    #[error("received input from relay '{relay}', which is on neither of its sides")]
    UnexpectedRelay { relay: RelayName },
    #[error("the arriving batch has {keys} keys for {rows} records")]
    ArrivingKeyCount { keys: usize, rows: usize },
    #[error("{programs} output programs do not match {routes} output routes")]
    OutputProgramCount { programs: usize, routes: usize },
    #[error("an output program is not prepared")]
    OutputProgramUnavailable,
    #[error("failed to build the matched Arrow batches")]
    MatchedBatch,
    #[error(
        "correlator output has {rows} Arrow rows, {keys} branch keys, {metadata} metadata rows, \
         {materialized} materialized-state rows, and {acks} ACK sets"
    )]
    OutputShape {
        rows: usize,
        keys: usize,
        metadata: usize,
        materialized: usize,
        acks: usize,
    },
    #[error("failed to build the output batch")]
    OutputBatch,
    #[error("failed to build the timeout batch for relay '{relay}'")]
    TimeoutBatch { relay: RelayName },
    #[error("failed to forward the timeout message to relay '{relay}'")]
    ForwardTimeout { relay: RelayName },
}

/// A correlation that failed as a whole, together with the acknowledgements of every message it
/// held. The correlator reports it under its node policy, which resolves them.
#[derive(Debug)]
pub(super) struct CorrelatorFailure {
    pub(super) error: Report<CorrelatorError>,
    pub(super) acks: Vec<AckSet>,
}

pub(super) struct CorrelatorOutputCompileContext<'a> {
    pub(super) processor: &'a ModelName,
    pub(super) left_schema: StdArc<arrow_schema::Schema>,
    pub(super) left_sensitivity: VmSchemaSensitivity,
    pub(super) right_schema: StdArc<arrow_schema::Schema>,
    pub(super) right_sensitivity: VmSchemaSensitivity,
    pub(super) output_relay: &'a RelayName,
    pub(super) output_schema: StdArc<arrow_schema::Schema>,
    pub(super) output_sensitivity: VmSchemaSensitivity,
    pub(super) construction: &'a RouteConstruction,
    pub(super) runtime: RuntimeVmCompileContext<'a>,
}

impl CorrelatorOutputCompileContext<'_> {
    pub(super) fn compile(
        self,
    ) -> error_stack::Result<CompiledCorrelatorOutputProgram, ProcessorCompileError> {
        let invalid_output = || ProcessorCompileError::CorrelatorOutputInvalid {
            processor: self.processor.clone(),
            relay: self.output_relay.clone(),
        };
        let parsed = nervix_vm::lower_declared_route_construction(
            self.construction,
            SemanticScopePolicy::write_only("output"),
            &self.output_schema,
        )
        .change_context_lazy(invalid_output)?;
        if !parsed.inner.invoke.is_empty() || parsed.inner.set.is_empty() {
            return Err(Report::new(ProcessorCompileError::CorrelatorOutputShape {
                processor: self.processor.clone(),
                relay: self.output_relay.clone(),
            }));
        }
        let error_sites = compiled_message_error_sites(
            &parsed,
            &vec![MessageErrorOperation::Set; parsed.inner.set.len()],
            Some(MessageErrorOperation::RouteWhere),
        )
        .change_context_lazy(invalid_output)?;
        let original_parsed = parsed.clone();
        let mut bindings = vec![
            VmCompileBinding::readonly("left", self.left_schema.clone())
                .with_sensitivity(self.left_sensitivity),
            VmCompileBinding::readonly("right", self.right_schema.clone())
                .with_sensitivity(self.right_sensitivity),
            VmCompileBinding::writeonly("output", self.output_schema.clone())
                .with_sensitivity(self.output_sensitivity.clone()),
        ];
        if let Some(binding) = self.runtime.branch_binding() {
            bindings.push(binding);
        }
        let local_namespaces = HashSet::from_iter([
            "left".to_string(),
            "right".to_string(),
            "output".to_string(),
            BRANCH_NAMESPACE.to_string(),
        ]);
        let (materialized_bindings, materialized_interest) =
            referenced_materialized_stream_bindings(
                &original_parsed,
                &local_namespaces,
                self.runtime.available_materialized_streams,
                self.runtime.current_parametrization,
            )
            .change_context_lazy(invalid_output)?;
        bindings.extend(materialized_bindings);
        let (parsed, pending_lookup_calls) =
            rewrite_lookup_hash_map_program(&parsed, self.runtime.available_lookups)
                .change_context_lazy(invalid_output)?;
        let (lookup_hash_maps, lookup_binding) = compile_lookup_hash_map_calls(
            pending_lookup_calls,
            "output",
            &bindings,
            self.runtime.udfs,
            self.runtime.settings,
        )
        .change_context_lazy(invalid_output)?;
        if let Some(lookup_binding) = lookup_binding {
            bindings.push(lookup_binding);
        }
        let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
            &parsed,
            self.output_schema.clone(),
            self.output_sensitivity.clone(),
            bindings,
            self.runtime.compile_options(VmCompileOptions {
                output_mode: VmOutputMode::ExplicitOnly,
                ..VmCompileOptions::default()
            }),
        )
        .change_context_lazy(|| ProcessorCompileError::CorrelatorOutputCompile {
            processor: self.processor.clone(),
            relay: self.output_relay.clone(),
        })?;
        Ok(CompiledCorrelatorOutputProgram {
            program: CompiledProgramWithMaterializedInterest {
                compiled: Arc::new(compiled),
                materialized_interest,
                output_namespace_input: OutputNamespaceInput::Uninitialized,
                lookup_hash_maps,
                error_sites,
            },
        })
    }
}

// Counted per thread so a test observes only the programs it ran itself, while the rest of the
// suite correlates in parallel.
#[cfg(test)]
nervix_primitives::thread_local! {
    pub(super) static CORRELATOR_KEY_VM_EXECUTIONS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
    pub(super) static CORRELATOR_OUTPUT_VM_EXECUTIONS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[derive(Debug, Clone)]
pub(super) struct CorrelatorMaterializedState {
    pub(super) left: Arc<CorrelatorSideInputs>,
    pub(super) right: Arc<CorrelatorSideInputs>,
}

impl CorrelatorMaterializedState {
    pub(super) fn value(&self, name: &str) -> Option<&RuntimeValue> {
        self.right
            .values
            .get(name)
            .or_else(|| self.left.values.get(name))
    }

    pub(super) fn snapshot(&self) -> HashMap<String, RuntimeValue> {
        if Arc::ptr_eq(&self.left, &self.right) {
            return self.right.values.clone();
        }
        let mut snapshot = self.left.values.clone();
        snapshot.extend(
            self.right
                .values
                .iter()
                .map(|(name, value)| (name.clone(), value.clone())),
        );
        snapshot
    }
}

pub(super) struct CorrelatorMatchedBatch {
    pub(super) carrier: Arc<RuntimeRecordBatch>,
    pub(super) keys: Vec<Option<BranchKey>>,
    pub(super) metadata: Vec<RuntimeRecordMetadata>,
    pub(super) materialized_state: Vec<CorrelatorMaterializedState>,
}

impl CorrelatorMatchedBatch {
    pub(super) fn from_correlations(
        correlations: &[(CorrelatorPendingMessage, CorrelatorPendingMessage)],
        programs: &[&CompiledCorrelatorOutputProgram],
    ) -> error_stack::Result<Self, CorrelatorError> {
        if correlations.is_empty() {
            return Err(Report::new(CorrelatorError::NoMatches));
        }
        if let Some((left, right)) = correlations
            .iter()
            .find(|(left, right)| left.message.key != right.message.key)
        {
            return Err(Report::new(CorrelatorError::MixedBranchKeys {
                left: BranchScope::from(&left.message.key),
                right: BranchScope::from(&right.message.key),
            }));
        }
        let left_rows = correlations
            .iter()
            .map(|(left, _)| &left.message.record)
            .collect::<Vec<_>>();
        let right_rows = correlations
            .iter()
            .map(|(_, right)| &right.message.record)
            .collect::<Vec<_>>();
        let left =
            RuntimeRecordBatch::from_rows(left_rows[0].batch().schema(), left_rows.iter().copied())
                .change_context(CorrelatorError::SideRows {
                    side: CorrelatorSide::Left,
                })?;
        let right = RuntimeRecordBatch::from_rows(
            right_rows[0].batch().schema(),
            right_rows.iter().copied(),
        )
        .change_context(CorrelatorError::SideRows {
            side: CorrelatorSide::Right,
        })?;
        let materialized_state = correlations
            .iter()
            .map(|(left, right)| CorrelatorMaterializedState {
                left: left.materialized_state.clone(),
                right: right.materialized_state.clone(),
            })
            .collect::<Vec<_>>();
        let materialized_fields = Self::materialized_fields(programs)?;
        let carrier = Arc::new(correlator_input_batch(
            &left,
            &right,
            &materialized_fields,
            &materialized_state,
        )?);
        Ok(Self {
            carrier,
            keys: correlations
                .iter()
                .map(|(left, _)| left.message.key.clone())
                .collect(),
            metadata: correlations
                .iter()
                .map(|(left, right)| {
                    correlator_output_metadata(
                        left.message.record.metadata(),
                        right.message.record.metadata(),
                    )
                })
                .collect(),
            materialized_state,
        })
    }

    pub(super) fn materialized_fields(
        programs: &[&CompiledCorrelatorOutputProgram],
    ) -> error_stack::Result<Vec<StdArc<arrow_schema::Field>>, CorrelatorError> {
        let mut fields = BTreeMap::<String, StdArc<arrow_schema::Field>>::new();
        for program in programs {
            let schemas = std::iter::once(&program.program.compiled.input_schema).chain(
                program
                    .program
                    .lookup_hash_maps
                    .iter()
                    .map(|call| &call.key_program.input_schema),
            );
            for schema in schemas {
                for field in schema
                    .fields()
                    .iter()
                    .filter(|field| field.name().starts_with("relay_state."))
                {
                    if let Some(existing) = fields.get(field.name())
                        && existing.as_ref() != field.as_ref()
                    {
                        return Err(Report::new(CorrelatorError::ConflictingMaterializedField {
                            field: field.name().clone(),
                        }));
                    }
                    fields.insert(field.name().clone(), field.clone());
                }
            }
        }
        Ok(fields.into_values().collect())
    }

    pub(super) fn row_count(&self) -> usize {
        self.carrier.batch().num_rows()
    }

    pub(super) fn source_message(
        &self,
        row: usize,
        acks: AckSet,
    ) -> error_stack::Result<RelayMessage, CorrelatorError> {
        let metadata = self.metadata.get(row).cloned().ok_or_else(|| {
            Report::new(CorrelatorError::MetadataRowOutOfRange {
                row,
                rows: self.metadata.len(),
            })
        })?;
        let key = self.keys.get(row).cloned().ok_or_else(|| {
            Report::new(CorrelatorError::BranchKeyRowOutOfRange {
                row,
                keys: self.keys.len(),
            })
        })?;
        let record = RuntimeRow::new(self.carrier.clone(), row, metadata)
            .change_context(CorrelatorError::OutputRow { row })?;
        Ok(RelayMessage { key, record, acks })
    }
}

/// The records one correlator branch holds waiting for their partners, each side by the key its
/// records wait under, and what an inspection reads of them.
///
/// Every record that starts or stops waiting does so through this state, which keeps each side's
/// journal in step with it, so an inspection copies what the branch held at the end of any event in
/// constant time. An arriving record looks only at the records waiting under an equal key.
#[derive(Debug, Default)]
pub(super) struct CorrelatorBranchState {
    left: waiting::WaitingSide,
    right: waiting::WaitingSide,
    held_left: HeldRowsJournal<HeldCorrelatorRecord>,
    held_right: HeldRowsJournal<HeldCorrelatorRecord>,
    line: Option<nervix_execution::HeldLine>,
    waiting_inputs: HashMap<usize, usize>,
    waiting_input_bytes: u64,
    /// How many of the waiting records still owe their source an answer. A record that a `DETACHED`
    /// input brought owes none.
    unanswered: usize,
}

/// The materialized values a batch of records observed together at arrival.
#[derive(Debug, Default)]
pub(super) struct CorrelatorSideInputs {
    values: HashMap<String, RuntimeValue>,
    memory: Option<nervix_execution::HeldBytes>,
}

impl CorrelatorSideInputs {
    /// The captured values by their `relay_state.<relay>.<field>` names. A field without a value
    /// was null when the records arrived.
    pub(super) fn values(&self) -> &HashMap<String, RuntimeValue> {
        &self.values
    }
}

/// One record of a correlator branch, from its arrival until it pairs, times out or is released.
#[derive(Debug)]
pub(super) struct CorrelatorPendingMessage {
    pub(super) received_at: Timestamp,
    pub(super) message: RelayMessage,
    pub(super) materialized_state: Arc<CorrelatorSideInputs>,
    /// Where its side's journal lists the record while it waits, and `None` before it waits.
    held: Option<HeldEntry>,
    /// The order the record started waiting in on its side, across the keys records wait under.
    arrival: u64,
}

pub(super) fn correlator_input_batch(
    left: &RuntimeRecordBatch,
    right: &RuntimeRecordBatch,
    materialized_fields: &[StdArc<arrow_schema::Field>],
    materialized_state: &[CorrelatorMaterializedState],
) -> error_stack::Result<RuntimeRecordBatch, CorrelatorError> {
    let row_count = left.batch().num_rows();
    if right.batch().num_rows() != row_count || materialized_state.len() != row_count {
        return Err(Report::new(CorrelatorError::InputRowCount {
            left: row_count,
            right: right.batch().num_rows(),
            materialized: materialized_state.len(),
        }));
    }
    let mut fields = Vec::with_capacity(
        left.schema().fields().len() + right.schema().fields().len() + materialized_fields.len(),
    );
    let mut columns = Vec::with_capacity(fields.capacity());
    for (namespace, batch) in [("left", left), ("right", right)] {
        for (index, field) in batch.schema().fields().iter().enumerate() {
            fields.push(StdArc::new(arrow_schema::Field::new(
                format!("{namespace}.{}", field.name()),
                field.data_type().clone(),
                field.is_nullable(),
            )));
            columns.push(batch.batch().column(index).clone());
        }
    }
    for field in materialized_fields {
        let column = runtime_values_input_column(
            materialized_state
                .iter()
                .map(|state| state.value(field.name())),
            row_count,
            field,
        )
        .change_context_lazy(|| CorrelatorError::MaterializedColumn {
            field: field.name().clone(),
        })?;
        fields.push(field.clone());
        columns.push(column.to_array_ref());
    }
    let schema = StdArc::new(arrow_schema::Schema::new(fields));
    let batch = if columns.is_empty() {
        RecordBatch::try_new_with_options(
            schema.clone(),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(row_count)),
        )
    } else {
        RecordBatch::try_new(schema.clone(), columns)
    }
    .change_context(CorrelatorError::InputBatch)?;
    RuntimeRecordBatch::from_record_batch(schema, batch).change_context(CorrelatorError::InputBatch)
}

pub(super) fn correlator_output_metadata(
    left: &RuntimeRecordMetadata,
    right: &RuntimeRecordMetadata,
) -> RuntimeRecordMetadata {
    RuntimeRecordMetadata::from_ingested_at_watermarks(
        left.ingested_at_low_watermark()
            .min(right.ingested_at_low_watermark()),
        left.ingested_at_high_watermark()
            .max(right.ingested_at_high_watermark()),
    )
}

pub(super) type CorrelatorOutputOutcome = Result<Option<RelayMessage>, Box<PlannedMessageError>>;

pub(super) fn correlator_output_batch_errors(
    processor: &ModelName,
    matched: &CorrelatorMatchedBatch,
    acks: Vec<AckSet>,
    execution_now: Timestamp,
    class: MessageErrorClass,
    reason: &str,
    operation: MessageErrorOperation,
) -> Vec<CorrelatorOutputOutcome> {
    acks.into_iter()
        .enumerate()
        .map(|(row, acks)| {
            let source = matched.source_message(row, acks).verified(
                "the correlator output batch is built row-aligned with the ACKs it was given",
            );
            Err(Box::new(planned_message_error(
                source,
                raised_message_error(
                    execution_now,
                    class,
                    format!("correlator '{}' {reason}", processor.as_str()),
                    operation,
                    None,
                    std::iter::empty(),
                ),
                None,
                matched.materialized_state[row].snapshot(),
                execution_now,
            )))
        })
        .collect()
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "external Arrow row selection and the bounded executor own their generic effects"
    )
)]
pub(super) async fn evaluate_correlator_output_batch(
    run: ProgramRun<'_>,
    processor: &ModelName,
    program: &CompiledCorrelatorOutputProgram,
    matched: &CorrelatorMatchedBatch,
    acks: Vec<AckSet>,
) -> Result<Vec<CorrelatorOutputOutcome>, CorrelatorFailure> {
    let ProgramRun {
        executor,
        now: execution_now,
        ack_timing,
    } = run;
    let row_count = matched.row_count();
    if matched.keys.len() != row_count
        || matched.metadata.len() != row_count
        || matched.materialized_state.len() != row_count
        || acks.len() != row_count
    {
        let error = Report::new(CorrelatorError::OutputShape {
            rows: row_count,
            keys: matched.keys.len(),
            metadata: matched.metadata.len(),
            materialized: matched.materialized_state.len(),
            acks: acks.len(),
        });
        return Err(CorrelatorFailure { error, acks });
    }
    let side_inputs = HashMap::default();
    let lookup_columns = match ack_timing
        .keep_alive_while_pending(
            acks.as_slice(),
            compute_lookup_hash_map_columns(
                executor,
                &program.program,
                &FilterMapBatchInputs {
                    carrier: &matched.carrier,
                    namespace_batches: &[],
                    keys: &matched.keys,
                    side_inputs: &side_inputs,
                    ingest_metadata: None,
                },
                execution_now,
                None,
            ),
        )
        .await
    {
        Ok(columns) => columns,
        Err(error) => {
            return Ok(correlator_output_batch_errors(
                processor,
                matched,
                acks,
                execution_now,
                MessageErrorClass::EVALUATION,
                &format!("failed to prepare TO output lookup inputs: {error}"),
                MessageErrorOperation::Set,
            ));
        }
    };
    let uninitialized = VmUninitializedInput {
        fields: program
            .program
            .compiled
            .input_schema
            .fields()
            .iter()
            .filter(|field| field.name().starts_with("output."))
            .map(|field| field.name().clone())
            .collect(),
    };
    let input = match project_vm_input_batch(
        &program.program.compiled.input_schema,
        &VmInputProjectionSources {
            carrier: &matched.carrier,
            namespace_batches: &[],
            strict_namespaces: &["left", "right"],
            keys: &matched.keys,
            side_inputs: &side_inputs,
            ingest_metadata: None,
            lookup_columns: &lookup_columns,
            uninitialized: Some(&uninitialized),
        },
        None,
    ) {
        Ok(input) => input,
        Err(error) => {
            return Ok(correlator_output_batch_errors(
                processor,
                matched,
                acks,
                execution_now,
                MessageErrorClass::INTERNAL,
                &format!("failed to build TO output input batch: {error}"),
                MessageErrorOperation::Set,
            ));
        }
    };
    #[cfg(test)]
    CORRELATOR_OUTPUT_VM_EXECUTIONS.with(|executions| executions.set(executions.get() + 1));
    let result = match ack_timing
        .keep_alive_while_pending(
            acks.as_slice(),
            execute_program_with_selection_in_context(
                executor,
                &program.program.compiled,
                &input,
                &VmExecutionContext {
                    now: execution_now,
                    injector: None,
                },
            ),
        )
        .await
    {
        Ok(result) => result,
        Err(error) => {
            return Ok(correlator_output_batch_errors(
                processor,
                matched,
                acks,
                execution_now,
                MessageErrorClass::INTERNAL,
                &format!("failed to evaluate TO output: {error}"),
                MessageErrorOperation::Set,
            ));
        }
    };
    if result.selected_rows.len() != result.batch.row_count() {
        return Ok(correlator_output_batch_errors(
            processor,
            matched,
            acks,
            execution_now,
            MessageErrorClass::INTERNAL,
            &format!(
                "TO output produced {} rows for {} selected correlations",
                result.batch.row_count(),
                result.selected_rows.len()
            ),
            MessageErrorOperation::Finalize,
        ));
    }
    let mut seen = BooleanBufferBuilder::new(row_count);
    seen.append_n(row_count, false);
    for input_row in result.selected_rows.iter() {
        if input_row >= row_count {
            return Ok(correlator_output_batch_errors(
                processor,
                matched,
                acks,
                execution_now,
                MessageErrorClass::INTERNAL,
                &format!("TO output selected row {input_row} outside its {row_count} correlations"),
                MessageErrorOperation::Finalize,
            ));
        }
        if seen.get_bit(input_row) {
            return Ok(correlator_output_batch_errors(
                processor,
                matched,
                acks,
                execution_now,
                MessageErrorClass::INTERNAL,
                &format!("TO output selected correlation row {input_row} more than once"),
                MessageErrorOperation::Finalize,
            ));
        }
        seen.set_bit(input_row, true);
    }
    let mut pending_acks = acks.into_iter().map(Some).collect::<Vec<_>>();
    let mut outcomes = (0..row_count).map(|_| None).collect::<Vec<_>>();
    /// One correlation that produced output: the row of the VM output batch it landed on, the
    /// input row it correlates, and the message that carries that input row's ACKs.
    struct SuccessfulCorrelation {
        output_row: usize,
        input_row: usize,
        source: RelayMessage,
    }

    let invalid_outputs = InvalidOutputRows::new(&result.batch);
    let mut successful = Vec::<SuccessfulCorrelation>::new();
    for (output_row, input_row) in result.selected_rows.iter().enumerate() {
        let acks = pending_acks[input_row]
            .take()
            .verified("the selection lists each input row at most once, so its ACK is taken once");
        let source = matched.source_message(input_row, acks).verified(
            "the correlator output batch is built row-aligned with the ACKs it was given",
        );
        if let Some(side_error) = result.batch.errors().row(output_row).first() {
            outcomes[input_row] = Some(Err(Box::new(planned_message_error(
                source,
                program.program.structured_side_error(
                    execution_now,
                    format!(
                        "correlator '{}' TO output side error {}: {} at {}",
                        processor.as_str(),
                        side_error.code().as_str(),
                        side_error.reason,
                        side_error.span
                    ),
                    side_error.span,
                    MessageErrorOperation::Set,
                ),
                captured_partial_output(&result.batch, output_row),
                matched.materialized_state[input_row].snapshot(),
                execution_now,
            ))));
            continue;
        }
        let invalid_fields = invalid_outputs.fields(output_row);
        if !invalid_fields.is_empty() {
            outcomes[input_row] = Some(Err(Box::new(planned_message_error(
                source,
                raised_message_error(
                    execution_now,
                    MessageErrorClass::VALIDATION,
                    format!(
                        "correlator '{}' failed to finalize TO output row",
                        processor.as_str()
                    ),
                    MessageErrorOperation::Finalize,
                    None,
                    invalid_fields,
                ),
                captured_partial_output(&result.batch, output_row),
                matched.materialized_state[input_row].snapshot(),
                execution_now,
            ))));
            continue;
        }
        successful.push(SuccessfulCorrelation {
            output_row,
            input_row,
            source,
        });
    }
    for (input_row, acks) in pending_acks.into_iter().enumerate() {
        if let Some(acks) = acks {
            acks.ack_success();
            outcomes[input_row] = Some(Ok(None));
        }
    }

    if !successful.is_empty() {
        let output_rows = successful
            .iter()
            .map(|correlation| correlation.output_row)
            .collect::<Vec<_>>();
        match vm_typed_batch_selected_rows_to_runtime_batch(&result.batch, &output_rows) {
            Ok(output) => {
                let output = Arc::new(output);
                for (output_row, correlation) in successful.into_iter().enumerate() {
                    let input_row = correlation.input_row;
                    match RuntimeRow::new(
                        output.clone(),
                        output_row,
                        matched.metadata[input_row].clone(),
                    ) {
                        Ok(record) => {
                            let RelayMessage { key, acks, .. } = correlation.source;
                            outcomes[input_row] =
                                Some(Ok(Some(RelayMessage { key, record, acks })));
                        }
                        Err(error) => {
                            outcomes[input_row] = Some(Err(Box::new(planned_message_error(
                                correlation.source,
                                raised_message_error(
                                    execution_now,
                                    MessageErrorClass::INTERNAL,
                                    error.to_string(),
                                    MessageErrorOperation::Finalize,
                                    None,
                                    std::iter::empty(),
                                ),
                                None,
                                matched.materialized_state[input_row].snapshot(),
                                execution_now,
                            ))));
                        }
                    }
                }
            }
            Err(error) => {
                for correlation in successful {
                    let output_row = correlation.output_row;
                    let input_row = correlation.input_row;
                    outcomes[input_row] = Some(Err(Box::new(planned_message_error(
                        correlation.source,
                        raised_message_error(
                            execution_now,
                            MessageErrorClass::VALIDATION,
                            format!(
                                "correlator '{}' failed to finalize TO output row: {error}",
                                processor.as_str()
                            ),
                            MessageErrorOperation::Finalize,
                            None,
                            invalid_outputs.fields(output_row),
                        ),
                        captured_partial_output(&result.batch, output_row),
                        matched.materialized_state[input_row].snapshot(),
                        execution_now,
                    ))));
                }
            }
        }
    }

    Ok(outcomes
        .into_iter()
        .map(|outcome| outcome.verified("the loops above assign an outcome to every input row"))
        .collect())
}

pub(super) struct CorrelatorOutputContext<'a> {
    pub(super) branch: &'a mut BranchRuntime,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    pub(super) output_routes: &'a mut RelayProcessorOutputsNode,
}

pub(super) async fn enqueue_correlator_output(
    context: CorrelatorOutputContext<'_>,
    output_index: usize,
    messages: Vec<RelayMessage>,
    execution_now: Timestamp,
) {
    let CorrelatorOutputContext {
        branch,
        node_kind,
        processor,
        output_routes,
    } = context;
    if messages.is_empty() {
        return;
    }
    let Some(output) = output_routes.routes.get_mut(output_index) else {
        for message in messages {
            message.acks.no_ack(format!(
                "correlator '{}' has no output destination at index {}",
                processor.as_str(),
                output_index
            ));
        }
        return;
    };
    let output_relay = output.relay.clone();
    let output_schema = match branch.relay_schema(&output_relay) {
        Ok(schema) => schema,
        Err(error) => {
            for message in messages {
                branch
                    .runtime
                    .handle_message_error(
                        MessageErrorSourceContext {
                            routing: branch.routing_snapshot.as_deref(),
                            domain: &branch.domain,
                            node_kind,
                            node: processor,
                            execution_now,
                        },
                        message,
                        // Its output relay's schema is installed with the correlator, so a missing
                        // one is Nervix breaking its own contract.
                        MessageErrorFailure::new(
                            Some(ErrorArmsSite::Route(output_index)),
                            MessageErrorClass::INTERNAL,
                            error.to_string(),
                            MessageErrorOperation::Finalize,
                        ),
                    )
                    .await;
            }
            return;
        }
    };
    let batch = match build_stream_record_batch_preserving_acks(output_schema, messages) {
        Ok(batch) => batch,
        Err(failure) => {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                failure.preserved.iter(),
                &failure.error.change_context(CorrelatorError::OutputBatch),
            );
            return;
        }
    };
    let domain_clock = branch.domain_clock.clone();
    let snapshot = match domain_clock.snapshot() {
        Ok(snapshot) => snapshot,
        Err(error) => {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                batch.acks.iter(),
                &error.change_context(RouteOutputError::BufferClock),
            );
            return;
        }
    };
    let should_flush = match output.enqueue(batch, &domain_clock, &snapshot) {
        Ok(should_flush) => should_flush,
        Err(error) => {
            let pending = output.take_pending();
            let acks = pending
                .iter()
                .flat_map(|batch| batch.acks.iter().cloned())
                .collect::<Vec<_>>();
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                acks.iter(),
                &error.change_context(RouteOutputError::StartFlushDeadline {
                    relay: output_relay.clone(),
                }),
            );
            return;
        }
    };
    if !should_flush {
        return;
    }
    let pending = output.take_pending();
    let pending_acks = pending
        .iter()
        .flat_map(|batch| batch.acks.iter().cloned())
        .collect::<Vec<_>>();
    let forwarded = match RelayRecordBatch::concat(pending) {
        Ok(batch) => batch,
        Err(error) => {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                pending_acks.iter(),
                &error.change_context(RouteOutputError::Concatenate {
                    relay: output_relay.clone(),
                }),
            );
            return;
        }
    };
    let dispatched = branch
        .dispatch_output(
            output,
            ModelKind::Correlator,
            &ModelName::from(&RelayName::from(processor)),
            &forwarded,
        )
        .await;
    match dispatched {
        Ok(()) => {
            for ack in &forwarded.acks {
                ack.ack_success();
            }
        }
        Err(rejected) => {
            // The relay's owner on another node can take the first pairs before the rest fails.
            let refused = rejected.release_taken(&forwarded.acks);
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                refused,
                &rejected.cause.change_context(RouteOutputError::Forward {
                    relay: output_relay.clone(),
                }),
            );
        }
    }
}

pub(super) struct CorrelatorTimeoutContext<'a> {
    pub(super) branch: &'a mut BranchRuntime,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    pub(super) execution_now: Timestamp,
}

pub(super) async fn handle_correlator_timeout_action(
    context: CorrelatorTimeoutContext<'_>,
    action: &CorrelationTimeoutAction,
    message: RelayMessage,
) {
    let CorrelatorTimeoutContext {
        branch,
        node_kind,
        processor,
        execution_now,
    } = context;
    match action {
        CorrelationTimeoutAction::Drop => {
            message.acks.ack_success();
        }
        CorrelationTimeoutAction::SendTo { relay } => {
            let output = RelayProcessorOutputNode {
                relay: relay.clone(),
                construction: RouteConstruction {
                    inherit: Some(nervix_models::Inheritance::All),
                    ..RouteConstruction::default()
                },
                flush_policy: None,
                pending: Vec::new(),
                flush_timer: BranchBufferTimer::default(),
                compiled_program: None,
                held: super::held_batches::HeldBatchLine::of(
                    &branch.executor,
                    nervix_models::HeldMemoryHolder::Buffers,
                )
                .buffer(),
            };
            let output_schema = match branch.relay_schema(relay) {
                Ok(schema) => schema,
                Err(error) => {
                    branch
                        .runtime
                        .handle_message_error(
                            MessageErrorSourceContext {
                                routing: branch.routing_snapshot.as_deref(),
                                domain: &branch.domain,
                                node_kind,
                                node: processor,
                                execution_now,
                            },
                            message,
                            MessageErrorFailure::new(
                                None,
                                MessageErrorClass::INTERNAL,
                                error.to_string(),
                                MessageErrorOperation::Publish,
                            ),
                        )
                        .await;
                    return;
                }
            };
            let batch =
                match build_stream_record_batch_preserving_acks(output_schema, vec![message]) {
                    Ok(batch) => batch,
                    Err(failure) => {
                        // The timed-out record fails explicitly, with its acknowledgement: its relay's
                        // schema is validated against its side's, so only Nervix breaking its own
                        // contract leaves the record unable to reach it.
                        branch.runtime.handle_internal_processor_error_for_acks(
                            &branch.domain,
                            node_kind,
                            processor,
                            failure.preserved.iter(),
                            &failure.error.change_context(CorrelatorError::TimeoutBatch {
                                relay: relay.clone(),
                            }),
                        );
                        return;
                    }
                };
            let dispatched = branch
                .dispatch_output(
                    &output,
                    ModelKind::Correlator,
                    &ModelName::from(&RelayName::from(processor)),
                    &batch,
                )
                .await;
            match dispatched {
                Ok(()) => {
                    for ack in batch.acks.iter() {
                        ack.ack_success();
                    }
                }
                Err(rejected) => {
                    branch.runtime.handle_internal_processor_error_for_acks(
                        &branch.domain,
                        node_kind,
                        processor,
                        batch.acks.iter(),
                        &rejected
                            .cause
                            .change_context(CorrelatorError::ForwardTimeout {
                                relay: relay.clone(),
                            }),
                    );
                }
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use ahash::HashMap;
    use nervix_models::{CorrelationTimeoutAction, ParseAsType};
    use nervix_primitives::sync::{Arc, StdArc};

    use super::*;
    use crate::{
        runtime_ack::{AckOutcome, AckSet},
        runtime_schema::{
            RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow, RuntimeValue, test_runtime_row,
        },
    };
    #[test]
    fn correlator_runtime_rows_use_only_left_and_right_scopes() {
        let left = test_runtime_row([
            ("id".to_string(), RuntimeValue::U32(1)),
            (
                "relay_state.profiles.status".to_string(),
                RuntimeValue::String("active".to_string()),
            ),
        ]);
        let right = test_runtime_row([("id".to_string(), RuntimeValue::U32(2))]);
        let left = RuntimeRecordBatch::from_rows(left.batch().schema(), std::iter::once(&left))
            .expect("left batch should build");
        let right = RuntimeRecordBatch::from_rows(right.batch().schema(), std::iter::once(&right))
            .expect("right batch should build");
        let materialized_state = [CorrelatorMaterializedState {
            left: Arc::new(CorrelatorSideInputs::default()),
            right: Arc::new(CorrelatorSideInputs::default()),
        }];
        let combined = correlator_input_batch(&left, &right, &[], &materialized_state)
            .expect("correlator inputs should form one Arrow batch")
            .runtime_row(0, RuntimeRecordMetadata::test())
            .expect("correlator inputs should form one Arrow row");

        assert_eq!(row_value(&combined, "left.id"), Some(RuntimeValue::U32(1)));
        assert_eq!(row_value(&combined, "right.id"), Some(RuntimeValue::U32(2)));
        assert_eq!(
            row_value(&combined, "left.relay_state.profiles.status"),
            Some(RuntimeValue::String("active".to_string()))
        );
        assert_eq!(row_value(&combined, "relay_state.profiles.status"), None);
        assert_eq!(row_value(&combined, "id"), None);
    }

    /// A branch of the correlator `join_payments` in the domain `settle`, over `routing`.
    fn correlator_branch(runtime: &Runtime, routing: DomainRoutingSnapshot) -> BranchRuntime {
        let domain = domain("settle");
        let processor = named::<ModelName>("join_payments");
        let root_relay = named::<RelayName>("orders");
        let source = runtime
            .inner
            .metrics
            .resolve_node_batch_metrics(NodeBatchMetricsSpec {
                unit: Unit::SINGLE,
                domain: &domain,
                kind: ModelKind::Correlator,
                node: &processor,
                relay: &root_relay,
                physical_node_id: None,
                direction: "sent",
                branch: None,
            });
        BranchRuntime {
            key: None,
            work: None,
            remote_ack_timing: runtime.remote_ack_timing().clone(),
            executor: runtime.executor().clone(),
            unit_tenure: None,
            runtime: runtime.clone(),
            domain: domain.clone(),
            routing: None,
            routing_snapshot: Some(StdArc::new(routing)),
            domain_clock: test_domain_clock(&domain),
            owner: NodeUnitRef::new(
                NodeRef::new(ModelKind::Correlator, processor.clone()),
                Unit::SINGLE,
            ),
            root_relay,
            relays: HashMap::default(),
            materialized_states: HashMap::default(),
            relay_state_epoch: None,
            processors: HashMap::default(),
            metrics: BranchRuntimeMetrics {
                source_dirty: BranchMetricsMark::default(),
                processor_dirty: HashMap::default(),
                source: Some(source),
                source_input: None,
                processor_inputs: HashMap::default(),
                processor_outputs: HashMap::default(),
            },
            _held: None,
        }
    }

    #[nervix_primitives::test]
    async fn a_timed_out_record_whose_timeout_batch_cannot_be_built_fails_with_an_internal_error() {
        let runtime = Runtime::default();
        let processor = named::<ModelName>("join_payments");
        let unpaid = named::<RelayName>("unpaid_orders");
        // The timeout relay's schema holds none of the record's fields, so the one-row batch that
        // would carry the timed-out record there cannot be built.
        let routing = DomainRoutingSnapshot {
            relay_schemas: HashMap::from_iter([(
                unpaid.clone(),
                test_schema(&[("amount", ParseAsType::I64)]),
            )]),
            ..DomainRoutingSnapshot::default()
        };
        let mut branch = correlator_branch(&runtime, routing);
        let (acks, completion) = AckSet::root();
        let timed_out = RelayMessage {
            key: None,
            record: test_runtime_row([("id".to_string(), RuntimeValue::U32(7))]),
            acks,
        };

        handle_correlator_timeout_action(
            CorrelatorTimeoutContext {
                branch: &mut branch,
                node_kind: ModelKind::Correlator,
                processor: &processor,
                execution_now: Timestamp::now(),
            },
            &CorrelationTimeoutAction::SendTo { relay: unpaid },
            timed_out,
        )
        .await;

        let AckOutcome::NoAck(reason) = completion.wait().await else {
            panic!("a timed-out record whose timeout batch cannot be built is never acknowledged");
        };
        assert!(
            reason.starts_with("correlator 'join_payments' internal error in domain 'settle'"),
            "the timed-out record fails with the correlator's internal error instead of being \
             dropped: {reason}"
        );
    }

    #[nervix_primitives::test]
    async fn accepted_work_correlator_output_keeps_all_matched_pairs_while_waiting() {
        let left_schema = test_schema(&[("id", ParseAsType::U32)]);
        let right_schema = test_schema(&[("score", ParseAsType::I64)]);
        let output_schema = test_schema(&[
            ("tenant", ParseAsType::String),
            ("status", ParseAsType::String),
            ("score", ParseAsType::I64),
        ]);
        let parametrization = test_parametrization(&[("tenant", ParseAsType::String)]);
        let state_schema = test_schema(&[("status", ParseAsType::String)]);
        let materialized_specs = HashMap::from_iter([(
            named("profiles"),
            RuntimeMaterializedRelaySpec::new(
                state_schema.arrow_schema(),
                VmSchemaSensitivity::default(),
                parametrization.clone(),
            ),
        )]);
        let program = CorrelatorOutputCompileContext {
            processor: &named("join_profiles"),
            left_schema: left_schema.arrow_schema(),
            left_sensitivity: VmSchemaSensitivity::default(),
            right_schema: right_schema.arrow_schema(),
            right_sensitivity: VmSchemaSensitivity::default(),
            output_relay: &named("joined_profiles"),
            output_schema: output_schema.arrow_schema(),
            output_sensitivity: VmSchemaSensitivity::default(),
            construction: &construction(
                "SET tenant = branch.tenant, status = relay_state.profiles.status, score = \
                 right.score WHERE relay_state.profiles.status != \"blocked\"",
            ),
            runtime: RuntimeVmCompileContext {
                settings: offloaded_vm_settings(),
                available_materialized_streams: &materialized_specs,
                available_lookups: &HashMap::default(),
                current_parametrization: &parametrization,
                udfs: None,
            },
        }
        .compile()
        .expect("correlator output should compile");
        let left_batch = Arc::new(
            left_schema
                .batch_from_test_rows([
                    [("id".to_string(), RuntimeValue::U32(7))],
                    [("id".to_string(), RuntimeValue::U32(8))],
                ])
                .expect("left rows should build"),
        );
        let right_batch = Arc::new(
            right_schema
                .batch_from_test_rows([
                    [("score".to_string(), RuntimeValue::I64(41))],
                    [("score".to_string(), RuntimeValue::I64(42))],
                ])
                .expect("right rows should build"),
        );
        let now = Timestamp::now();
        let key = string_branch_key("tenant", "acme");
        let correlation = |row, status: &str| {
            let state = Arc::new(CorrelatorSideInputs {
                values: HashMap::from_iter([(
                    "relay_state.profiles.status".to_string(),
                    RuntimeValue::String(status.to_string()),
                )]),
                memory: None,
            });
            (
                CorrelatorPendingMessage::arriving(
                    now,
                    RelayMessage {
                        key: key.clone(),
                        record: RuntimeRow::new(
                            left_batch.clone(),
                            row,
                            RuntimeRecordMetadata::test(),
                        )
                        .expect("left row should exist"),
                        acks: AckSet::empty(),
                    },
                    Arc::new(CorrelatorSideInputs::default()),
                ),
                CorrelatorPendingMessage::arriving(
                    now,
                    RelayMessage {
                        key: key.clone(),
                        record: RuntimeRow::new(
                            right_batch.clone(),
                            row,
                            RuntimeRecordMetadata::test(),
                        )
                        .expect("right row should exist"),
                        acks: AckSet::empty(),
                    },
                    state,
                ),
            )
        };
        let correlations = (0..1025)
            .map(|row| correlation(row % 2, if row % 2 == 0 { "active" } else { "paused" }))
            .collect::<Vec<_>>();
        let matched = CorrelatorMatchedBatch::from_correlations(&correlations, &[&program])
            .expect("matched pairs should form one Arrow batch");
        CORRELATOR_OUTPUT_VM_EXECUTIONS.with(|executions| executions.set(0));

        let executor = single_worker_executor();
        let outcomes = accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuSemaphore::DataPath,
            evaluate_correlator_output_batch(
                ProgramRun {
                    executor: &executor,
                    now,
                    ack_timing: &SharedRemoteAckTiming::default(),
                },
                &named("join_profiles"),
                &program,
                &matched,
                vec![AckSet::empty(); 1025],
            ),
        )
        .await
        .expect("batched correlator output should evaluate");
        let messages = outcomes
            .into_iter()
            .map(|outcome| match outcome {
                Ok(Some(message)) => message,
                Ok(None) => panic!("route WHERE must retain every eligible pair"),
                Err(error) => panic!("correlator output should succeed: {}", error.error.message),
            })
            .collect::<Vec<_>>();

        assert_eq!(
            CORRELATOR_OUTPUT_VM_EXECUTIONS.with(std::cell::Cell::get),
            1,
            "all matched pairs for one route must share one output VM execution"
        );
        assert_eq!(messages.len(), 1025);
        for (row, message) in messages.iter().enumerate() {
            assert_eq!(
                row_value(&message.record, "score"),
                Some(RuntimeValue::I64(if row % 2 == 0 { 41 } else { 42 }))
            );
        }
        assert_eq!(
            row_value(&messages[0].record, "status"),
            Some(RuntimeValue::String("active".to_string()))
        );
        assert_eq!(
            row_value(&messages[1].record, "status"),
            Some(RuntimeValue::String("paused".to_string()))
        );
        assert_eq!(
            row_value(&messages[0].record, "score"),
            Some(RuntimeValue::I64(41))
        );
        assert_eq!(
            row_value(&messages[1].record, "score"),
            Some(RuntimeValue::I64(42))
        );
        let output_batch = messages[0].record.batch().clone();
        let relay_batch = build_stream_record_batch_preserving_acks(output_schema, messages)
            .expect("batched correlator output should form one relay batch");
        assert!(
            Arc::ptr_eq(&relay_batch.batch, &output_batch),
            "relay batching must preserve the correlator's shared output allocation"
        );

        let (held, held_completion) = AckSet::root();
        let Err(shape) = evaluate_correlator_output_batch(
            ProgramRun {
                executor: &Executor::default(),
                now,
                ack_timing: &SharedRemoteAckTiming::default(),
            },
            &named("join_profiles"),
            &program,
            &matched,
            vec![held],
        )
        .await
        else {
            panic!("one acknowledgement set cannot answer for 1025 matched pairs");
        };
        assert_eq!(
            shape.error.current_context().to_string(),
            "correlator output has 1025 Arrow rows, 1025 branch keys, 1025 metadata rows, 1025 \
             materialized-state rows, and 1 ACK sets"
        );
        let reason = format!("{:#}", shape.error);
        for acks in shape.acks {
            acks.no_ack(reason.clone());
        }
        assert_eq!(held_completion.wait().await, AckOutcome::NoAck(reason));
    }

    /// The message a failed operation reports to the processor that called it.
    fn failure<T, C: error_stack::Context>(result: error_stack::Result<T, C>) -> String {
        let Err(error) = result else {
            panic!("the operation must fail");
        };
        error.current_context().to_string()
    }

    #[test]
    fn correlator_compilation_rejects_setless_outputs() {
        let schema = test_schema(&[("id", ParseAsType::U32)]);
        let processor = named("join_profiles");
        let output_relay = named("joined_profiles");
        let where_only = construction("WHERE left.id = right.id");
        let lookups = HashMap::default();
        let materialized_streams = HashMap::default();
        let setless = CorrelatorOutputCompileContext {
            processor: &processor,
            left_schema: schema.arrow_schema(),
            left_sensitivity: VmSchemaSensitivity::default(),
            right_schema: schema.arrow_schema(),
            right_sensitivity: VmSchemaSensitivity::default(),
            output_relay: &output_relay,
            output_schema: schema.arrow_schema(),
            output_sensitivity: VmSchemaSensitivity::default(),
            construction: &where_only,
            runtime: RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &materialized_streams,
                available_lookups: &lookups,
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        };
        assert_eq!(
            failure(setless.compile()),
            "correlator 'join_profiles' TO output 'joined_profiles' must contain SET assignments \
             and may contain WHERE"
        );
    }

    #[test]
    fn correlator_batches_reject_empty_mixed_and_misaligned_matches() {
        assert_eq!(
            failure(CorrelatorMatchedBatch::from_correlations(&[], &[])),
            "cannot batch zero correlator matches"
        );

        let now = Timestamp::now();
        let pending = |tenant: &str| {
            CorrelatorPendingMessage::arriving(
                now,
                RelayMessage {
                    key: string_branch_key("tenant", tenant),
                    record: test_runtime_row([("id".to_string(), RuntimeValue::U32(7))]),
                    acks: AckSet::empty(),
                },
                Arc::new(CorrelatorSideInputs::default()),
            )
        };
        let fingerprint = |tenant: &str| {
            string_branch_key("tenant", tenant)
                .assured("a tenant names a branch")
                .fingerprint()
        };
        assert_eq!(
            failure(CorrelatorMatchedBatch::from_correlations(
                &[(pending("acme"), pending("globex"))],
                &[],
            )),
            format!(
                "correlator match cannot combine branch {} with branch {}",
                fingerprint("acme"),
                fingerprint("globex")
            )
        );

        let row = test_runtime_row([("id".to_string(), RuntimeValue::U32(1))]);
        let one = RuntimeRecordBatch::from_rows(row.batch().schema(), std::iter::once(&row))
            .expect("one row should form a batch");
        let two = RuntimeRecordBatch::from_rows(row.batch().schema(), [&row, &row].into_iter())
            .expect("two rows should form a batch");
        assert_eq!(
            failure(correlator_input_batch(&one, &two, &[], &[])),
            "correlator input has 1 left rows, 2 right rows, and 0 materialized-state rows"
        );

        let matched = CorrelatorMatchedBatch {
            carrier: Arc::new(one),
            keys: Vec::new(),
            metadata: vec![RuntimeRecordMetadata::test()],
            materialized_state: Vec::new(),
        };
        assert_eq!(
            failure(matched.source_message(1, AckSet::empty())),
            "correlator output row 1 is outside 1 metadata rows"
        );
        assert_eq!(
            failure(matched.source_message(0, AckSet::empty())),
            "correlator output row 0 is outside 0 branch keys"
        );
    }
}
