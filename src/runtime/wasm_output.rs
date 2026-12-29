use error_stack::{Report, ResultExt as _};

use super::{
    message_error_program::{MessageErrorProgramInput, MessageErrorRemains},
    *,
};
use crate::runtime_schema::{
    IpcMessages, IpcStreamError, StreamEnding, UnsupportedFieldKind, rows_beyond_decimal_digits,
};

pub(super) struct WasmOutputContext<'a> {
    pub(super) branch: &'a mut BranchRuntime,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    pub(super) output_routes: &'a mut RelayProcessorOutputsNode,
    pub(super) input_schema: &'a Arc<CompiledSchema>,
    pub(super) output_schemas: &'a [(RelayName, Arc<CompiledSchema>)],
    pub(super) key: &'a Option<BranchKey>,
    pub(super) module: &'a WasmBranchModule,
    pub(super) callback: WasmCallbackOutput,
    /// Where the rows the guest builds without carrying any input start their roots.
    pub(super) result_roots: &'a NewRowRoots,
    /// What such a row came of: the input the callback was given, or the guest alone at a timeout
    /// of its own.
    pub(super) origin: WorkOrigin,
    pub(super) execution_now: Timestamp,
}

/// The guest callback whose output a dispatch forwards.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(super) enum WasmCallbackOutput {
    /// The output of processing one input batch.
    #[strum(serialize = "message")]
    Process,
    /// The output a guest-requested timeout emitted.
    #[strum(serialize = "timeout output")]
    Timeout,
    /// The output a guest released when the host asked it to flush before a quiesce.
    #[strum(serialize = "quiesce flush output")]
    QuiesceFlush,
}

pub(super) struct WasmDecodedOutputBatch {
    pub(super) batch: RelayRecordBatch,
    pub(super) uninitialized_columns: HashSet<usize>,
}

impl WasmDecodedOutputBatch {
    pub(super) fn materialize_uninitialized_for_relay(
        &mut self,
    ) -> error_stack::Result<(), WasmOutputError> {
        let schema = self.batch.arrow_schema();
        for column_index in &self.uninitialized_columns {
            let field = schema.fields().get(*column_index).ok_or_else(|| {
                Report::new(WasmOutputError::UninitializedColumnOutOfRange {
                    column_index: *column_index,
                })
            })?;
            if !field.is_nullable() {
                return Err(Report::new(WasmOutputError::RequiredFieldUninitialized {
                    field: field.name().clone(),
                }));
            }
        }
        self.uninitialized_columns.clear();
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct WasmMaterializedOutput {
    pub(super) output_route_index: usize,
    pub(super) schema: Arc<CompiledSchema>,
    pub(super) batch: RuntimeRecordBatch,
    pub(super) acks: WasmAckSidecar,
    pub(super) uninitialized_columns: HashSet<usize>,
    decimal_errors: Vec<WasmOutputDecimalError>,
}

#[derive(Debug)]
struct WasmOutputDecimalError {
    row: usize,
    field: usize,
    input: Option<RuntimeRow>,
}

#[derive(Debug, Error)]
pub(super) enum WasmOutputError {
    #[error("uninitialized output column {column_index} is outside the relay schema")]
    UninitializedColumnOutOfRange { column_index: usize },
    #[error("required relay field '{field}' remains uninitialized")]
    RequiredFieldUninitialized { field: String },
    #[error("WASM output Arrow schema does not match its relay schema")]
    OutputSchemaMismatch,
    #[error("failed to build the WASM output relay batch")]
    OutputRelayBatch,
    #[error("expected an output envelope at callback index {envelope_index}")]
    UnexpectedEnvelopeKind { envelope_index: usize },
    #[error("WASM output group at callback index {envelope_index} has no routed outputs")]
    EmptyOutputGroup { envelope_index: usize },
    #[error("unknown WASM output relay '{output_relay}'")]
    UnknownOutputRelay { output_relay: String },
    #[error(
        "WASM output relay '{output_relay}' has {actual} columns, but its destination schema has \
         {expected} fields"
    )]
    RoutedOutputColumnCountMismatch {
        output_relay: String,
        expected: usize,
        actual: usize,
    },
    #[error("WASM output group has invalid generated Arrow IPC: {defect}")]
    InvalidGeneratedArrowIpc { defect: WasmGeneratedIpcDefect },
    #[error("WASM generated Arrow IPC has {actual} record batches instead of exactly one")]
    GeneratedRecordBatchCount { actual: usize },
    #[error(
        "WASM output relay '{output_relay}' field {field_index} ('{field_name}') references \
         generated column {column_index}, but the generated pool has {generated_column_count} \
         columns"
    )]
    GeneratedColumnOutOfRange {
        output_relay: String,
        field_index: usize,
        field_name: String,
        column_index: u32,
        generated_column_count: usize,
    },
    #[error("WASM generated column {column_index} is not referenced by any routed output")]
    UnreferencedGeneratedColumn { column_index: usize },
    #[error(
        "WASM output relay '{output_relay}' field {field_index} ('{field_name}') references \
         incompatible generated column {column_index}: expected {expected}, actual {actual}"
    )]
    GeneratedColumnTypeMismatch {
        output_relay: String,
        field_index: usize,
        field_name: String,
        column_index: u32,
        expected: String,
        actual: String,
    },
    #[error(
        "WASM output relay '{output_relay}' field {field_index} ('{field_name}') references \
         generated column {column_index} with {actual} rows, but the routed output has {expected} \
         rows"
    )]
    GeneratedColumnRowCountMismatch {
        output_relay: String,
        field_index: usize,
        field_name: String,
        column_index: u32,
        expected: usize,
        actual: usize,
    },
    #[error(
        "WASM output relay '{output_relay}' field {field_index} references input column \
         {column_index}, but the input schema has {input_column_count} fields"
    )]
    InputColumnOutOfRange {
        output_relay: String,
        field_index: usize,
        column_index: u32,
        input_column_count: usize,
    },
    #[error(
        "WASM output relay '{output_relay}' field {field_index} references incompatible input \
         column {column_index}: expected {expected}, actual {actual}"
    )]
    InputColumnTypeMismatch {
        output_relay: String,
        field_index: usize,
        column_index: u32,
        expected: String,
        actual: String,
    },
    #[error("WASM output relay '{output_relay}' row {row_index} is missing a source token")]
    MissingSourceToken {
        output_relay: String,
        row_index: usize,
    },
    #[error(
        "WASM output relay '{output_relay}' row {row_index} references unknown source token \
         {token}"
    )]
    UnknownSourceToken {
        output_relay: String,
        row_index: usize,
        token: u64,
    },
    #[error(
        "WASM output relay '{output_relay}' row {row_index} source token {token} is absent from \
         row lineage"
    )]
    SourceTokenNotCarried {
        output_relay: String,
        row_index: usize,
        token: u64,
    },
    #[error("invalid WASM token decision for token {token}: {defect}")]
    InvalidTokenDecision {
        token: u64,
        defect: WasmTokenDecisionDefect,
    },
    #[error("failed to build WASM output batch for relay '{output_relay}'")]
    OutputBatchBuild { output_relay: String },
    #[error("failed to forward {output}")]
    Forward { output: WasmCallbackOutput },
    #[error("failed to materialize the output for relay '{relay}'")]
    MaterializeRouteOutput { relay: RelayName },
    #[error("failed to load the materialized state the route to relay '{relay}' reads")]
    RouteSideInputs { relay: RelayName },
    #[error("failed to materialize the input row of a message error")]
    MessageErrorInputRow,
}

/// What makes the Arrow IPC a guest generated unusable as the column pool of its output group.
#[derive(Debug, Clone, PartialEq, Eq, strum::Display)]
pub(super) enum WasmGeneratedIpcDefect {
    #[strum(to_string = "the IPC stream does not decode")]
    Unreadable,
    #[strum(to_string = "the IPC stream has {trailing} trailing bytes")]
    TrailingBytes { trailing: usize },
    #[strum(to_string = "encoded zero-column Arrow streams are not valid empty generated pools")]
    ZeroColumns,
    #[strum(to_string = "generated field {field_index} has non-empty name '{name}'")]
    NamedField { field_index: usize, name: String },
    #[strum(
        to_string = "generated field {field_index} declares {kind}, which no Nervix type is \
                     carried as"
    )]
    UnsupportedField {
        field_index: usize,
        kind: UnsupportedFieldKind,
    },
}

/// Why the acknowledgement token decisions one guest callback reported cannot be applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(super) enum WasmTokenDecisionDefect {
    #[strum(to_string = "carried token is unknown to this branch")]
    UnknownCarried,
    #[strum(to_string = "token occurs more than once in one output row")]
    RepeatedInRow,
    #[strum(to_string = "terminal {decision} token is unknown to this branch")]
    UnknownTerminal { decision: WasmTerminalDecision },
    #[strum(to_string = "token receives more than one terminal decision in one callback")]
    RepeatedTerminal,
    #[strum(to_string = "token is both carried and terminally completed in one callback")]
    CarriedAndTerminal,
}

/// The terminal decision a guest reported for an input token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(super) enum WasmTerminalDecision {
    #[strum(serialize = "ACK")]
    Ack,
    #[strum(serialize = "NACK")]
    Nack,
    #[strum(serialize = "message error")]
    MessageError,
}

pub(super) struct WasmOutputValidator<'a> {
    pub(super) ack_map: &'a WasmAckMap,
    pub(super) input_schema: &'a Arc<CompiledSchema>,
    pub(super) output_schemas: &'a [(RelayName, Arc<CompiledSchema>)],
    pub(super) output_routes: &'a RelayProcessorOutputsNode,
}

impl WasmOutputValidator<'_> {
    pub(super) fn validate(
        &self,
        outputs: Vec<WasmEnvelope>,
    ) -> error_stack::Result<Vec<WasmMaterializedOutput>, WasmOutputError> {
        self.validate_token_decisions(&outputs)?;
        let mut materialized = Vec::new();
        for (envelope_index, output) in outputs.into_iter().enumerate() {
            materialized.extend(self.materialize_group(envelope_index, output)?);
        }
        Ok(materialized)
    }

    pub(super) fn validate_token_decisions(
        &self,
        outputs: &[WasmEnvelope],
    ) -> error_stack::Result<(), WasmOutputError> {
        let mut carried_tokens = HashSet::<u64>::default();
        let mut terminal_tokens = HashSet::<u64>::default();
        for (envelope_index, output) in outputs.iter().enumerate() {
            let WasmEnvelope::Output { outputs, .. } = output else {
                return Err(Report::new(WasmOutputError::UnexpectedEnvelopeKind {
                    envelope_index,
                }));
            };
            if outputs.is_empty() {
                return Err(Report::new(WasmOutputError::EmptyOutputGroup {
                    envelope_index,
                }));
            }
            for output in outputs {
                for (row_index, row) in output.acks.rows.iter().enumerate() {
                    if let Some(source_token) = row.source_token
                        && !self.ack_map.contains_key(&source_token.0)
                    {
                        return Err(Report::new(WasmOutputError::UnknownSourceToken {
                            output_relay: output.output_relay.clone(),
                            row_index,
                            token: source_token.0,
                        }));
                    }
                    let mut row_tokens = HashSet::<u64>::default();
                    for token in &row.tokens {
                        if !self.ack_map.contains_key(&token.0) {
                            return Err(Report::new(WasmOutputError::InvalidTokenDecision {
                                token: token.0,
                                defect: WasmTokenDecisionDefect::UnknownCarried,
                            }));
                        }
                        if !row_tokens.insert(token.0) {
                            return Err(Report::new(WasmOutputError::InvalidTokenDecision {
                                token: token.0,
                                defect: WasmTokenDecisionDefect::RepeatedInRow,
                            }));
                        }
                        carried_tokens.insert(token.0);
                    }
                }
                for token_set in &output.acks.acked {
                    self.validate_terminal_tokens(
                        &token_set.tokens,
                        &mut terminal_tokens,
                        WasmTerminalDecision::Ack,
                    )?;
                }
                for token_set in &output.acks.nacked {
                    self.validate_terminal_tokens(
                        &token_set.tokens,
                        &mut terminal_tokens,
                        WasmTerminalDecision::Nack,
                    )?;
                }
                for token_set in &output.acks.message_errors {
                    self.validate_terminal_tokens(
                        &token_set.tokens,
                        &mut terminal_tokens,
                        WasmTerminalDecision::MessageError,
                    )?;
                }
            }
        }
        if let Some(token) = carried_tokens.intersection(&terminal_tokens).next() {
            return Err(Report::new(WasmOutputError::InvalidTokenDecision {
                token: *token,
                defect: WasmTokenDecisionDefect::CarriedAndTerminal,
            }));
        }
        Ok(())
    }

    pub(super) fn validate_terminal_tokens(
        &self,
        tokens: &[WasmAckToken],
        terminal_tokens: &mut HashSet<u64>,
        decision: WasmTerminalDecision,
    ) -> error_stack::Result<(), WasmOutputError> {
        for token in tokens {
            if !self.ack_map.contains_key(&token.0) {
                return Err(Report::new(WasmOutputError::InvalidTokenDecision {
                    token: token.0,
                    defect: WasmTokenDecisionDefect::UnknownTerminal { decision },
                }));
            }
            if !terminal_tokens.insert(token.0) {
                return Err(Report::new(WasmOutputError::InvalidTokenDecision {
                    token: token.0,
                    defect: WasmTokenDecisionDefect::RepeatedTerminal,
                }));
            }
        }
        Ok(())
    }

    pub(super) fn materialize_group(
        &self,
        envelope_index: usize,
        output: WasmEnvelope,
    ) -> error_stack::Result<Vec<WasmMaterializedOutput>, WasmOutputError> {
        let WasmEnvelope::Output {
            generated_arrow_ipc_batch,
            outputs,
        } = output
        else {
            return Err(Report::new(WasmOutputError::UnexpectedEnvelopeKind {
                envelope_index,
            }));
        };
        if outputs.is_empty() {
            return Err(Report::new(WasmOutputError::EmptyOutputGroup {
                envelope_index,
            }));
        }
        let generated_batch = self.decode_generated_batch(&generated_arrow_ipc_batch)?;
        let generated_column_count = match generated_batch.as_ref() {
            Some(generated_batch) => generated_batch.num_columns(),
            None => 0,
        };
        let mut referenced_generated_columns = vec![false; generated_column_count];
        let mut materialized = Vec::with_capacity(outputs.len());
        for output in outputs {
            materialized.push(self.materialize_routed_output(
                output,
                generated_batch.as_ref(),
                &mut referenced_generated_columns,
            )?);
        }
        if let Some(column_index) = referenced_generated_columns
            .iter()
            .position(|referenced| !referenced)
        {
            return Err(Report::new(WasmOutputError::UnreferencedGeneratedColumn {
                column_index,
            }));
        }
        Ok(materialized)
    }

    pub(super) fn materialize_routed_output(
        &self,
        output: WasmRoutedOutput,
        generated_batch: Option<&RecordBatch>,
        referenced_generated_columns: &mut [bool],
    ) -> error_stack::Result<WasmMaterializedOutput, WasmOutputError> {
        let WasmRoutedOutput {
            output_relay,
            columns,
            acks,
        } = output;
        let output_identifier = RelayName::parse(&output_relay).map_err(|cause| {
            cause.change_context(WasmOutputError::UnknownOutputRelay {
                output_relay: output_relay.clone(),
            })
        })?;
        let Some(schema) = wasm_output_schema(self.output_schemas, &output_identifier) else {
            return Err(Report::new(WasmOutputError::UnknownOutputRelay {
                output_relay,
            }));
        };
        let Some(output_route_index) = self
            .output_routes
            .routes
            .iter()
            .position(|route| route.relay == output_identifier)
        else {
            return Err(Report::new(WasmOutputError::UnknownOutputRelay {
                output_relay,
            }));
        };
        let destination_schema = schema.arrow_schema();
        let destination_fields = destination_schema.fields();
        if columns.len() != destination_fields.len() {
            return Err(Report::new(
                WasmOutputError::RoutedOutputColumnCountMismatch {
                    output_relay,
                    expected: destination_fields.len(),
                    actual: columns.len(),
                },
            ));
        }
        let has_input_columns = columns.iter().any(WasmOutputColumnRef::is_input);
        self.validate_source_tokens(&output_relay, &acks.rows, has_input_columns)?;
        let mut uninitialized_columns = HashSet::default();
        let mut invalid_decimal_fields = BTreeMap::new();
        let arrays = columns
            .into_iter()
            .zip(destination_fields)
            .enumerate()
            .map(|(field_index, (column, destination_field))| match column {
                WasmOutputColumnRef::Generated { column_index } => {
                    let generated_column_count = match generated_batch {
                        Some(generated_batch) => generated_batch.num_columns(),
                        None => 0,
                    };
                    let generated_index = column_index.arch_into();
                    let Some(generated_batch) = generated_batch else {
                        return Err(Report::new(WasmOutputError::GeneratedColumnOutOfRange {
                            output_relay: output_relay.clone(),
                            field_index,
                            field_name: destination_field.name().to_string(),
                            column_index,
                            generated_column_count,
                        }));
                    };
                    let generated_schema = generated_batch.schema();
                    let Some(generated_field) = generated_schema.fields().get(generated_index)
                    else {
                        return Err(Report::new(WasmOutputError::GeneratedColumnOutOfRange {
                            output_relay: output_relay.clone(),
                            field_index,
                            field_name: destination_field.name().to_string(),
                            column_index,
                            generated_column_count,
                        }));
                    };
                    let expected_generated_field = destination_field.as_ref().clone().with_name("");
                    if generated_field.as_ref() != &expected_generated_field {
                        return Err(Report::new(WasmOutputError::GeneratedColumnTypeMismatch {
                            output_relay: output_relay.clone(),
                            field_index,
                            field_name: destination_field.name().to_string(),
                            column_index,
                            expected: format!("{expected_generated_field:?}"),
                            actual: format!("{generated_field:?}"),
                        }));
                    }
                    if generated_batch.num_rows() != acks.rows.len() {
                        return Err(Report::new(
                            WasmOutputError::GeneratedColumnRowCountMismatch {
                                output_relay: output_relay.clone(),
                                field_index,
                                field_name: destination_field.name().to_string(),
                                column_index,
                                expected: acks.rows.len(),
                                actual: generated_batch.num_rows(),
                            },
                        ));
                    }
                    referenced_generated_columns[generated_index] = true;
                    let array = generated_batch.column(generated_index);
                    for row in rows_beyond_decimal_digits(array.as_ref()) {
                        invalid_decimal_fields.entry(row).or_insert(field_index);
                    }
                    Ok(array.clone())
                }
                WasmOutputColumnRef::Input { column_index } => self.materialize_input_column(
                    &output_relay,
                    field_index,
                    destination_field,
                    column_index,
                    &acks.rows,
                ),
                WasmOutputColumnRef::Uninitialized => {
                    uninitialized_columns.insert(field_index);
                    Ok(new_null_array(
                        destination_field.data_type(),
                        acks.rows.len(),
                    ))
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut decimal_errors = Vec::with_capacity(invalid_decimal_fields.len());
        for (row, field) in invalid_decimal_fields {
            let input = if let Some(token) = acks.rows[row].source_token {
                let source = self
                    .ack_map
                    .get(&token.0)
                    .verified("the source token of each output row was validated above");
                Some(
                    RuntimeRow::new(
                        source.input_batch.clone(),
                        source.input_row,
                        source.metadata.clone(),
                    )
                    .change_context(WasmOutputError::MessageErrorInputRow)?,
                )
            } else {
                None
            };
            decimal_errors.push(WasmOutputDecimalError { row, field, input });
        }
        let batch_failure = || WasmOutputError::OutputBatchBuild {
            output_relay: output_relay.clone(),
        };
        let record_batch = RecordBatch::try_new(destination_schema.clone(), arrays)
            .change_context_lazy(batch_failure)?;
        let batch = RuntimeRecordBatch::from_record_batch(destination_schema, record_batch)
            .change_context_lazy(batch_failure)?;
        Ok(WasmMaterializedOutput {
            output_route_index,
            schema: Arc::clone(schema),
            batch,
            acks,
            uninitialized_columns,
            decimal_errors,
        })
    }

    pub(super) fn decode_generated_batch(
        &self,
        ipc: &[u8],
    ) -> error_stack::Result<Option<RecordBatch>, WasmOutputError> {
        if ipc.is_empty() {
            return Ok(None);
        }
        let invalid =
            |defect: WasmGeneratedIpcDefect| WasmOutputError::InvalidGeneratedArrowIpc { defect };
        // Arrow's reader panics on a stream that declares what it does not expect, and the stream
        // is the guest's, so it is scanned before the reader reads any of it on this task.
        let scanned = match IpcMessages::ending(ipc, StreamEnding::MarkerOrEnd).scan(None) {
            Ok(scanned) => scanned,
            Err(refusal) => {
                let defect = match refusal.current_context() {
                    IpcStreamError::UnsupportedField { field, kind } => {
                        WasmGeneratedIpcDefect::UnsupportedField {
                            field_index: *field,
                            kind: *kind,
                        }
                    }
                    _ => WasmGeneratedIpcDefect::Unreadable,
                };
                return Err(refusal.change_context(invalid(defect)));
            }
        };
        let reader = scanned
            .reader()
            .change_context(invalid(WasmGeneratedIpcDefect::Unreadable))?;
        let actual_schema = reader.schema();
        let mut batches = reader
            .collect::<Result<Vec<_>, _>>()
            .change_context(invalid(WasmGeneratedIpcDefect::Unreadable))?;
        if scanned.trailing != 0 {
            return Err(Report::new(invalid(
                WasmGeneratedIpcDefect::TrailingBytes {
                    trailing: scanned.trailing,
                },
            )));
        }
        if batches.len() != 1 {
            return Err(Report::new(WasmOutputError::GeneratedRecordBatchCount {
                actual: batches.len(),
            }));
        }
        if actual_schema.fields().is_empty() {
            return Err(Report::new(invalid(WasmGeneratedIpcDefect::ZeroColumns)));
        }
        if let Some(field_index) = actual_schema
            .fields()
            .iter()
            .position(|field| !field.name().is_empty())
        {
            return Err(Report::new(invalid(WasmGeneratedIpcDefect::NamedField {
                field_index,
                name: actual_schema.field(field_index).name().clone(),
            })));
        }
        Ok(batches.pop())
    }

    pub(super) fn validate_source_tokens(
        &self,
        output_relay: &str,
        rows: &[WasmOutputRow],
        required: bool,
    ) -> error_stack::Result<(), WasmOutputError> {
        for (row_index, row) in rows.iter().enumerate() {
            let Some(source_token) = row.source_token else {
                if required {
                    return Err(Report::new(WasmOutputError::MissingSourceToken {
                        output_relay: output_relay.to_string(),
                        row_index,
                    }));
                }
                continue;
            };
            if !self.ack_map.contains_key(&source_token.0) {
                return Err(Report::new(WasmOutputError::UnknownSourceToken {
                    output_relay: output_relay.to_string(),
                    row_index,
                    token: source_token.0,
                }));
            }
            // Bounded by the ack tokens the guest attached to this one row, so a per-row set
            // would allocate more than the walk it replaces.
            if !row.tokens.contains(&source_token) {
                return Err(Report::new(WasmOutputError::SourceTokenNotCarried {
                    output_relay: output_relay.to_string(),
                    row_index,
                    token: source_token.0,
                }));
            }
        }
        Ok(())
    }

    pub(super) fn materialize_input_column(
        &self,
        output_relay: &str,
        field_index: usize,
        destination_field: &StdArc<arrow_schema::Field>,
        column_index: u32,
        rows: &[WasmOutputRow],
    ) -> error_stack::Result<ArrayRef, WasmOutputError> {
        let input_index = column_index.arch_into();
        let input_schema = self.input_schema.arrow_schema();
        let Some(source_field) = input_schema.fields().get(input_index) else {
            return Err(Report::new(WasmOutputError::InputColumnOutOfRange {
                output_relay: output_relay.to_string(),
                field_index,
                column_index,
                input_column_count: input_schema.fields().len(),
            }));
        };
        if source_field.data_type() != destination_field.data_type()
            || source_field.is_nullable() != destination_field.is_nullable()
        {
            return Err(Report::new(WasmOutputError::InputColumnTypeMismatch {
                output_relay: output_relay.to_string(),
                field_index,
                column_index,
                expected: format!("{destination_field:?}"),
                actual: format!("{source_field:?}"),
            }));
        }
        if rows.is_empty() {
            return Ok(new_empty_array(destination_field.data_type()));
        }
        let mut sources = Vec::with_capacity(rows.len());
        for (row_index, row) in rows.iter().enumerate() {
            let Some(source_token) = row.source_token else {
                return Err(Report::new(WasmOutputError::MissingSourceToken {
                    output_relay: output_relay.to_string(),
                    row_index,
                }));
            };
            let Some(source) = self.ack_map.get(&source_token.0) else {
                return Err(Report::new(WasmOutputError::UnknownSourceToken {
                    output_relay: output_relay.to_string(),
                    row_index,
                    token: source_token.0,
                }));
            };
            sources.push(source);
        }
        let first = sources[0];
        let one_batch = sources
            .iter()
            .all(|source| Arc::ptr_eq(&first.input_batch, &source.input_batch));
        if one_batch {
            let array = first.input_batch.batch().column(input_index);
            let identity = sources.len() == first.input_batch.batch().num_rows()
                && sources
                    .iter()
                    .enumerate()
                    .all(|(row, source)| source.input_row == row);
            if identity {
                return Ok(array.clone());
            }
            let start = first.input_row;
            let contiguous = sources
                .iter()
                .enumerate()
                .all(|(offset, source)| Some(source.input_row) == start.checked_add(offset));
            if contiguous {
                return Ok(array.slice(start, sources.len()));
            }
            let indices = UInt64Array::from_iter_values(
                sources.iter().map(|source| source.input_row.arch_into()),
            );
            return take_arrow_array(array.as_ref(), &indices, None).change_context(
                WasmOutputError::OutputBatchBuild {
                    output_relay: output_relay.to_string(),
                },
            );
        }
        let slices = sources
            .iter()
            .map(|source| {
                source
                    .input_batch
                    .batch()
                    .column(input_index)
                    .slice(source.input_row, 1)
            })
            .collect::<Vec<_>>();
        let arrays = slices
            .iter()
            .map(|array| array.as_ref())
            .collect::<Vec<_>>();
        concat_arrow_arrays(&arrays).change_context(WasmOutputError::OutputBatchBuild {
            output_relay: output_relay.to_string(),
        })
    }
}

/// What became of the output one guest callback emitted.
#[derive(Debug)]
pub(super) enum WasmOutputDispatch {
    /// All of it left for its routes, and the inputs the callback decided are held back.
    Dispatched,
    /// The guest emitted output it is not allowed to produce. None of it left, and the callback
    /// decided no input.
    Refused(Report<WasmInstanceError>),
    /// A part of valid output could not be built. The parts before it may have left, and every
    /// input the callback decided is held back.
    CutShort(Report<WasmInstanceError>),
}

/// Dispatch the output one guest callback emitted, and hold back the success of every input the
/// callback decided until the guest's state is saved after it.
pub(super) async fn dispatch_wasm_output_envelopes(
    context: WasmOutputContext<'_>,
    outputs: Vec<WasmEnvelope>,
    ack_map: &mut WasmAckMap,
    holds: &mut WasmCallbackHolds,
) -> WasmOutputDispatch {
    let WasmOutputContext {
        branch,
        node_kind,
        processor,
        output_routes,
        input_schema,
        output_schemas,
        key,
        module,
        callback,
        result_roots,
        origin,
        execution_now,
    } = context;
    let validated_outputs = match (WasmOutputValidator {
        ack_map,
        input_schema,
        output_schemas,
        output_routes,
    })
    .validate(outputs)
    {
        Ok(outputs) => outputs,
        Err(error) => return WasmOutputDispatch::Refused(module.emission_failure(error)),
    };
    for token in wasm_callback_decided_tokens(&validated_outputs) {
        let context = ack_map.get(&token).verified(
            "the guest output was validated against this ACK map above, and invalid output \
             returned early",
        );
        holds.hold(&context.acks);
    }
    let mut token_use_counts = wasm_output_token_use_counts(&validated_outputs);
    for output in validated_outputs {
        let arms = ErrorArmsSite::Route(output.output_route_index);
        apply_wasm_sidecar_terminal_decisions(
            WasmSidecarTerminalContext {
                branch,
                node_kind,
                processor,
                arms,
                execution_now,
            },
            ack_map,
            &output.acks,
        )
        .await;
        let built = relay_batch_from_wasm_output(
            key,
            output.schema,
            output.batch,
            output.acks.rows,
            output.uninitialized_columns,
            WasmOutputAttributionContext {
                ack_map,
                token_use_counts: &mut token_use_counts,
                result_roots,
                origin,
                execution_now,
            },
        );
        let mut output_batch = match built {
            Ok(output_batch) => output_batch,
            Err(error) => return WasmOutputDispatch::CutShort(module.emission_failure(error)),
        };
        let dispatch = WasmRouteDispatchContext {
            branch,
            node_kind,
            processor,
            arms,
            callback,
            execution_now,
        };
        if !output.decimal_errors.is_empty() {
            let Some(valid_rows) = dispatch
                .handle_decimal_errors(
                    output.output_route_index,
                    output_batch.batch,
                    output.decimal_errors,
                )
                .await
            else {
                continue;
            };
            output_batch.batch = valid_rows;
        }
        if output_batch.batch.message_count() == 0 {
            continue;
        }
        if let Some(acks) = dispatch_wasm_output_route(
            dispatch,
            output_batch,
            &mut output_routes.routes[output.output_route_index],
        )
        .await
        {
            for ack in acks.iter() {
                ack.ack_success();
            }
        } else {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                std::iter::empty::<&AckSet>(),
                &Report::new(WasmOutputError::Forward { output: callback }),
            );
        }
    }
    WasmOutputDispatch::Dispatched
}

pub(super) struct WasmRouteDispatchContext<'a> {
    pub(super) branch: &'a mut BranchRuntime,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    /// The arms of the route the output takes.
    pub(super) arms: ErrorArmsSite,
    pub(super) callback: WasmCallbackOutput,
    pub(super) execution_now: Timestamp,
}

impl WasmRouteDispatchContext<'_> {
    async fn handle_decimal_errors(
        &self,
        output_route_index: usize,
        mut batch: RelayRecordBatch,
        errors: Vec<WasmOutputDecimalError>,
    ) -> Option<RelayRecordBatch> {
        let rows = batch.record_batch().num_rows();
        let valid_count = rows.checked_sub(errors.len()).verified(
            "the output validator records at most one decimal error for each materialized row",
        );
        let mut valid_rows = Vec::with_capacity(valid_count);
        let mut next_row = 0;
        let schema = batch.arrow_schema();
        for WasmOutputDecimalError { row, field, input } in errors {
            valid_rows.extend(next_row..row);
            next_row = row
                .checked_add(1)
                .verified("the error row is below the batch length");
            let field = schema.field(field).name();
            let metadata = batch
                .metadata
                .row(row)
                .verified("the attributed WASM output has metadata for each materialized row");
            let acks = batch
                .acks
                .take_row(row)
                .verified("the error row is below the batch length");
            self.branch
                .runtime
                .handle_result_message_error(
                    MessageErrorSourceContext {
                        routing: self.branch.routing_snapshot.as_deref(),
                        domain: &self.branch.domain,
                        node_kind: self.node_kind,
                        node: self.processor,
                        execution_now: self.execution_now,
                    },
                    output_route_index,
                    MessageErrorProgramInput {
                        record: input.as_ref(),
                        key: &batch.keys[row],
                        metadata: &metadata,
                        acks: &acks,
                    },
                    raised_message_error(
                        self.execution_now,
                        MessageErrorClass::VALIDATION,
                        format!(
                            "WASM output field '{field}' exceeds its declared decimal precision"
                        ),
                        MessageErrorOperation::Wasm,
                        None,
                        [FieldPath::new(format!("output.{field}"))],
                    ),
                    MessageErrorRemains {
                        partial_output: None,
                        materialized_state: &HashMap::default(),
                        ingest_metadata: None,
                        payload: None,
                    },
                )
                .await;
        }
        valid_rows.extend(next_row..rows);
        match batch.take(&valid_rows) {
            Ok(batch) => Some(batch),
            Err(failure) => {
                self.branch
                    .runtime
                    .handle_internal_processor_error_for_acks(
                        &self.branch.domain,
                        self.node_kind,
                        self.processor,
                        failure.preserved.iter(),
                        &failure
                            .error
                            .change_context(WasmOutputError::OutputRelayBatch),
                    );
                None
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the admitted expression executor owns its generic effects")
    )]
    async fn dispatch_forwarded_batch(
        self,
        forwarded: RelayRecordBatch,
        output: &mut RelayProcessorOutputNode,
    ) -> Option<RowAcks> {
        match self
            .branch
            .dispatch_output(output, ModelKind::WasmProcessor, self.processor, &forwarded)
            .await
        {
            Ok(()) => Some(forwarded.acks),
            Err(rejected) => {
                let RelayRejection {
                    rows: rejected,
                    cause,
                } = *rejected;
                let admitted_rows = forwarded
                    .acks
                    .len()
                    .checked_sub(rejected.acks.len())
                    .assured("a relay dispatch returns only a rejected suffix of its input");
                self.branch
                    .runtime
                    .handle_internal_processor_error_for_acks(
                        &self.branch.domain,
                        self.node_kind,
                        self.processor,
                        rejected.acks.iter(),
                        &cause.change_context(RouteOutputError::Forward {
                            relay: output.relay.clone(),
                        }),
                    );
                self.branch
                    .runtime
                    .handle_internal_processor_error_for_acks(
                        &self.branch.domain,
                        self.node_kind,
                        self.processor,
                        std::iter::empty::<&AckSet>(),
                        &Report::new(WasmOutputError::Forward {
                            output: self.callback,
                        }),
                    );
                Some(forwarded.acks.slice(0..admitted_rows))
            }
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "the admitted expression executor owns its generic effects")
)]
pub(super) async fn dispatch_wasm_output_route(
    context: WasmRouteDispatchContext<'_>,
    mut decoded: WasmDecodedOutputBatch,
    output: &mut RelayProcessorOutputNode,
) -> Option<RowAcks> {
    let Some(program) = output.compiled_program.as_ref() else {
        if let Err(error) = decoded.materialize_uninitialized_for_relay() {
            context
                .branch
                .runtime
                .handle_internal_processor_error_for_acks(
                    &context.branch.domain,
                    context.node_kind,
                    context.processor,
                    decoded.batch.acks.iter(),
                    &error.change_context(WasmOutputError::MaterializeRouteOutput {
                        relay: output.relay.clone(),
                    }),
                );
            return None;
        }
        return context
            .dispatch_forwarded_batch(decoded.batch, output)
            .await;
    };
    let execution_now = context.execution_now;
    let routing = match context.branch.domain_routing() {
        Ok(routing) => routing,
        Err(error) => {
            context
                .branch
                .runtime
                .handle_internal_processor_error_for_acks(
                    &context.branch.domain,
                    context.node_kind,
                    context.processor,
                    decoded.batch.acks.iter(),
                    &error,
                );
            return None;
        }
    };
    let side_inputs = match context
        .branch
        .runtime
        .load_materialized_side_inputs(
            routing,
            &context.branch.domain,
            &decoded.batch.key,
            &program.materialized_interest,
        )
        .await
    {
        Ok(side_inputs) => side_inputs,
        Err(error) => {
            context
                .branch
                .runtime
                .handle_internal_processor_error_for_acks(
                    &context.branch.domain,
                    context.node_kind,
                    context.processor,
                    decoded.batch.acks.iter(),
                    &error.change_context(WasmOutputError::RouteSideInputs {
                        relay: output.relay.clone(),
                    }),
                );
            return None;
        }
    };
    let output_arrow_schema = decoded.batch.arrow_schema();
    let uninitialized_input = VmUninitializedInput {
        fields: decoded
            .uninitialized_columns
            .iter()
            .filter_map(|column_index| output_arrow_schema.fields().get(*column_index))
            .map(|field| format!("generated.{}", field.name()))
            .collect(),
    };
    let lookup_columns = match context
        .branch
        .remote_ack_timing
        .keep_alive_while_pending(
            &decoded.batch,
            compute_lookup_hash_map_columns(
                &context.branch.executor,
                program,
                &FilterMapBatchInputs {
                    carrier: &decoded.batch.batch,
                    namespace_batches: &[],
                    keys: &decoded.batch.keys,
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
            context
                .branch
                .runtime
                .handle_internal_processor_error_for_acks(
                    &context.branch.domain,
                    context.node_kind,
                    context.processor,
                    decoded.batch.acks.iter(),
                    &error.change_context(PlannedGeneralError::PrepareLookups {
                        operation: MessageErrorOperation::Set,
                    }),
                );
            return None;
        }
    };
    let vm_input = match project_vm_input_batch(
        &program.compiled.input_schema,
        &VmInputProjectionSources {
            carrier: &decoded.batch.batch,
            namespace_batches: &[],
            strict_namespaces: &[],
            keys: &decoded.batch.keys,
            side_inputs: &side_inputs,
            ingest_metadata: None,
            lookup_columns: &lookup_columns,
            uninitialized: Some(&uninitialized_input),
        },
        None,
    ) {
        Ok(input) => input,
        Err(error) => {
            context
                .branch
                .runtime
                .handle_internal_processor_error_for_acks(
                    &context.branch.domain,
                    context.node_kind,
                    context.processor,
                    decoded.batch.acks.iter(),
                    &error.change_context(PlannedGeneralError::PrepareInput {
                        operation: MessageErrorOperation::Set,
                    }),
                );
            return None;
        }
    };
    let executed = match context
        .branch
        .remote_ack_timing
        .keep_alive_while_pending(
            &decoded.batch,
            execute_program_with_selection_in_context(
                &context.branch.executor,
                &program.compiled,
                &vm_input,
                &VmExecutionContext {
                    now: execution_now,
                    injector: None,
                },
            ),
        )
        .await
    {
        Ok(executed) => executed,
        Err(error) => {
            context
                .branch
                .runtime
                .handle_internal_processor_error_for_acks(
                    &context.branch.domain,
                    context.node_kind,
                    context.processor,
                    decoded.batch.acks.iter(),
                    &error.change_context(PlannedGeneralError::Execute {
                        operation: MessageErrorOperation::Set,
                    }),
                );
            return None;
        }
    };
    let mut success_output_rows = Vec::new();
    let mut success_input_rows = Vec::new();
    let mut message_errors = Vec::new();
    for (output_row, input_row) in executed.selected_rows.iter().enumerate() {
        if let Some(side_error) = executed.batch.errors().row(output_row).first() {
            let partial_output = captured_partial_output(&executed.batch, output_row);
            let record = match decoded.batch.runtime_row(input_row) {
                Ok(record) => record,
                Err(error) => {
                    context
                        .branch
                        .runtime
                        .handle_internal_processor_error_for_acks(
                            &context.branch.domain,
                            context.node_kind,
                            context.processor,
                            decoded.batch.acks.iter(),
                            &error.change_context(PlannedGeneralError::MaterializeErrorInput {
                                operation: MessageErrorOperation::Set,
                                row: input_row,
                            }),
                        );
                    return None;
                }
            };
            message_errors.push(PendingProcessorOutputMessageError {
                row: input_row,
                key: decoded.batch.keys[input_row].clone(),
                record,
                error: program.structured_side_error(
                    execution_now,
                    format!(
                        "{} '{}' FILTER-MAP side error {}: {} at {}",
                        context.node_kind.as_str(),
                        context.processor.as_str(),
                        side_error.code().as_str(),
                        side_error.reason,
                        side_error.span
                    ),
                    side_error.span,
                    MessageErrorOperation::Set,
                ),
                partial_output,
                materialized_state: relay_state_snapshot_from_side_inputs(&side_inputs),
            });
            continue;
        }
        success_output_rows.push(output_row);
        success_input_rows.push(input_row);
    }
    let mut delivery_counts = vec![0usize; decoded.batch.acks.len()];
    for row in &success_input_rows {
        delivery_counts[*row] += 1;
    }
    for error in &message_errors {
        delivery_counts[error.row] += 1;
    }
    let (acks, work) = decoded.batch.acks.into_parts();
    let mut ack_queues = Vec::with_capacity(acks.len());
    for (row, ack) in acks.into_iter().enumerate() {
        let delivery_count = delivery_counts[row];
        if delivery_count == 0 {
            ack.ack_success();
            ack_queues.push(VecDeque::new());
            continue;
        }
        let mut queue = VecDeque::with_capacity(delivery_count);
        for _ in 1..delivery_count {
            queue.push_back(ack.attached());
        }
        queue.push_front(ack);
        ack_queues.push(queue);
    }
    let mut planned_errors = Vec::new();
    for error in message_errors {
        let Some(mut acks) = ack_queues[error.row].pop_front() else {
            continue;
        };
        if let Some(work) = &work {
            acks.hold(work.clone());
        }
        planned_errors.push(PlannedMessageError {
            message: RelayMessage {
                key: error.key,
                record: error.record,
                acks,
            },
            error: error.error,
            partial_output: error.partial_output,
            materialized_state: error.materialized_state,
            execution_now,
        });
    }
    context
        .branch
        .runtime
        .handle_planned_message_errors(
            context.branch.routing_snapshot.as_deref(),
            &context.branch.domain,
            NodeRef::new(context.node_kind, context.processor.clone()),
            Some(context.arms),
            planned_errors,
        )
        .await;
    if success_output_rows.is_empty() {
        return Some(RowAcks::default());
    }
    let output_batch = match vm_typed_batch_selected_rows_to_runtime_batch(
        &executed.batch,
        &success_output_rows,
    ) {
        Ok(batch) => batch,
        Err(error) => {
            context
                .branch
                .runtime
                .handle_internal_processor_error_for_acks(
                    &context.branch.domain,
                    context.node_kind,
                    context.processor,
                    ack_queues.iter().flatten(),
                    &error.change_context(PlannedGeneralError::MaterializeOutput {
                        operation: MessageErrorOperation::Set,
                    }),
                );
            return None;
        }
    };
    let metadata = decoded.batch.metadata.take(&success_input_rows).verified(
        "the program selects rows of this batch, whose metadata has one entry for every row",
    );
    let mut batch_acks = Vec::with_capacity(success_input_rows.len());
    for row in &success_input_rows {
        let Some(acks) = ack_queues[*row].pop_front() else {
            let mut unsettled = batch_acks;
            unsettled.extend(ack_queues.iter().flatten().cloned());
            context
                .branch
                .runtime
                .handle_internal_processor_error_for_acks(
                    &context.branch.domain,
                    context.node_kind,
                    context.processor,
                    unsettled.iter(),
                    &Report::new(ProcessorOutputError::SelectedRowAcks),
                );
            return None;
        };
        batch_acks.push(acks);
    }
    let dispatched_acks = batch_acks.clone();
    let forwarded = match RelayRecordBatch::from_filtered_parts(
        decoded.batch.key.clone(),
        output_batch,
        metadata,
        RowAcks::new(batch_acks, work),
    ) {
        Ok(batch) => batch,
        Err(error) => {
            let mut unsettled = dispatched_acks;
            unsettled.extend(ack_queues.iter().flatten().cloned());
            context
                .branch
                .runtime
                .handle_internal_processor_error_for_acks(
                    &context.branch.domain,
                    context.node_kind,
                    context.processor,
                    unsettled.iter(),
                    &error.change_context(PlannedGeneralError::BuildOutputBatch {
                        operation: MessageErrorOperation::Set,
                    }),
                );
            return None;
        }
    };
    context.dispatch_forwarded_batch(forwarded, output).await
}

pub(super) fn wasm_output_schema<'a>(
    output_schemas: &'a [(RelayName, Arc<CompiledSchema>)],
    output_relay: &RelayName,
) -> Option<&'a Arc<CompiledSchema>> {
    output_schemas
        .iter()
        .find_map(|(relay, schema)| (relay == output_relay).then_some(schema))
}

pub(super) fn wasm_output_token_use_counts(
    outputs: &[WasmMaterializedOutput],
) -> HashMap<u64, usize> {
    let mut token_use_counts = HashMap::<u64, usize>::default();
    for output in outputs {
        for row in &output.acks.rows {
            for token in &row.tokens {
                *token_use_counts.entry(token.0).or_default() += 1;
            }
        }
    }
    token_use_counts
}

pub(super) struct WasmSidecarTerminalContext<'a> {
    pub(super) branch: &'a BranchRuntime,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    /// The arms of the route the guest decided for.
    pub(super) arms: ErrorArmsSite,
    pub(super) execution_now: Timestamp,
}

pub(super) async fn apply_wasm_sidecar_terminal_decisions(
    context: WasmSidecarTerminalContext<'_>,
    ack_map: &mut WasmAckMap,
    sidecar: &WasmAckSidecar,
) {
    let WasmSidecarTerminalContext {
        branch,
        node_kind,
        processor,
        arms,
        execution_now,
    } = context;
    for message_error in &sidecar.message_errors {
        for token in &message_error.tokens {
            let context = ack_map.remove(&token.0).verified(
                "the guest output was validated against this ACK map above, and invalid output \
                 returned early",
            );
            let record = match context
                .input_batch
                .runtime_row(context.input_row, context.metadata.clone())
            {
                Ok(record) => record,
                Err(error) => {
                    branch.runtime.handle_internal_processor_error_for_acks(
                        &branch.domain,
                        node_kind,
                        processor,
                        std::iter::once(&context.acks),
                        &error.change_context(WasmOutputError::MessageErrorInputRow),
                    );
                    continue;
                }
            };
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
                    RelayMessage {
                        key: branch.key.clone(),
                        record,
                        acks: context.acks,
                    },
                    // The guest declared this message an error: it said no to this data.
                    MessageErrorFailure::new(
                        Some(arms),
                        MessageErrorClass::REFUSED,
                        message_error.reason.clone(),
                        MessageErrorOperation::Wasm,
                    ),
                )
                .await;
        }
    }
    for acked in &sidecar.acked {
        for token in &acked.tokens {
            let context = ack_map.remove(&token.0).verified(
                "the guest output was validated against this ACK map above, and invalid output \
                 returned early",
            );
            context.acks.ack_success();
        }
    }
    for nacked in &sidecar.nacked {
        for token in &nacked.tokens {
            let context = ack_map.remove(&token.0).verified(
                "the guest output was validated against this ACK map above, and invalid output \
                 returned early",
            );
            context.acks.no_ack(nacked.reason.clone());
        }
    }
}

pub(super) struct WasmOutputAttributionContext<'a> {
    pub(super) ack_map: &'a mut WasmAckMap,
    pub(super) token_use_counts: &'a mut HashMap<u64, usize>,
    /// Where a row that carries no input starts its root.
    pub(super) result_roots: &'a NewRowRoots,
    /// What a row that carries no input came of.
    pub(super) origin: WorkOrigin,
    pub(super) execution_now: Timestamp,
}

pub(super) fn relay_batch_from_wasm_output(
    key: &Option<BranchKey>,
    schema: Arc<CompiledSchema>,
    batch: RuntimeRecordBatch,
    rows: Vec<WasmOutputRow>,
    uninitialized_columns: HashSet<usize>,
    context: WasmOutputAttributionContext<'_>,
) -> error_stack::Result<WasmDecodedOutputBatch, WasmOutputError> {
    let WasmOutputAttributionContext {
        ack_map,
        token_use_counts,
        result_roots,
        origin,
        execution_now,
    } = context;
    let mut metadata = Vec::with_capacity(rows.len());
    let mut acks = Vec::with_capacity(rows.len());
    for row in rows {
        let source_context = row
            .source_token
            .and_then(|source_token| ack_map.get(&source_token.0));
        metadata.push(match source_context {
            Some(context) => context.metadata.clone(),
            None => {
                RuntimeRecordMetadata::from_ingested_at_watermarks(execution_now, execution_now)
            }
        });
        if row.tokens.is_empty() {
            // A row the guest built without carrying any input starts a root of its own, as a
            // window's result does: nothing upstream waits for it, and a drain counts it while it
            // is in motion.
            acks.push(result_roots.start(origin));
            continue;
        }
        let mut row_ack_sets = Vec::with_capacity(row.tokens.len());
        for token in row.tokens {
            let remaining_uses = token_use_counts.get_mut(&token.0).verified(
                "the use counts were built from this same validated output, which the ACK map \
                 still backs",
            );
            if *remaining_uses > 1 {
                *remaining_uses -= 1;
                let context = ack_map.get(&token.0).verified(
                    "the use counts were built from this same validated output, which the ACK map \
                     still backs",
                );
                row_ack_sets.push(context.acks.attached());
            } else {
                let context = ack_map.remove(&token.0).verified(
                    "the use counts were built from this same validated output, which the ACK map \
                     still backs",
                );
                row_ack_sets.push(context.acks);
            }
        }
        acks.push(AckSet::merged(row_ack_sets));
    }
    if batch.schema().as_ref() != schema.arrow_schema().as_ref() {
        return Err(Report::new(WasmOutputError::OutputSchemaMismatch));
    }
    let batch = RelayRecordBatch::from_filtered_parts(
        key.clone(),
        batch,
        RecordMetadataColumns::from_rows(metadata),
        acks,
    )
    .change_context(WasmOutputError::OutputRelayBatch)?;
    Ok(WasmDecodedOutputBatch {
        batch,
        uninitialized_columns,
    })
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use ahash::HashSet;
    use arrow_array::{Array, Int32Array, RecordBatch, StringArray};
    use arrow_schema::Schema as ArrowSchema;
    use nervix_models::ParseAsType;
    use nervix_primitives::{
        sync::{Arc, StdArc},
        time::timeout,
    };
    use nervix_wasm::{
        WasmAckSidecar, WasmAckToken, WasmAckTokenSet, WasmEnvelope, WasmOutputColumnRef,
        WasmOutputRow, WasmRoutedOutput,
    };

    use super::*;
    use crate::runtime_ack::{AckOutcome, AckRootTracker, AckSet};

    /// Roots counted on a tracker no domain shares, for a check that drives its rows alone.
    fn detached_result_roots() -> NewRowRoots {
        NewRowRoots::new(Arc::new(AckRootTracker::default()), None)
    }

    /// A row the guest builds without carrying any input, such as a summary it emits on a timeout
    /// after confirming its inputs itself, starts a root of its own on the domain's tracker. A
    /// drain counts the row until every consumer the relay handed it to answers, and nothing
    /// upstream waits for it: the input the guest did not carry into it stays the guest's.
    #[nervix_primitives::test]
    async fn a_wasm_row_without_input_is_counted_on_the_domain_tracker_until_its_consumer_answers()
    {
        let input_schema = test_schema(&[("value", ParseAsType::I32)]);
        let output_schema = test_schema(&[("total", ParseAsType::I32)]);
        let (_, mut ack_map) = wasm_input_for_values(&input_schema, &[2]).await;
        let field = output_schema.arrow_schema().field(0).clone();
        let ipc = wasm_guest_column(field, StdArc::new(Int32Array::from(vec![35])));
        let mut outputs = validate_wasm_test_outputs(
            &input_schema,
            &output_schema,
            &ack_map,
            vec![wasm_test_generated_output(
                ipc,
                vec![WasmOutputColumnRef::generated(0)],
                vec![WasmOutputRow {
                    tokens: Vec::new(),
                    source_token: None,
                }],
            )],
        )
        .expect("a summary row that carries no input must validate");
        let mut token_use_counts = wasm_output_token_use_counts(&outputs);
        let tracker = Arc::new(AckRootTracker::default());
        let output = outputs.remove(0);
        let summary = relay_batch_from_wasm_output(
            &None,
            output.schema,
            output.batch,
            output.acks.rows,
            HashSet::default(),
            WasmOutputAttributionContext {
                ack_map: &mut ack_map,
                token_use_counts: &mut token_use_counts,
                result_roots: &NewRowRoots::new(Arc::clone(&tracker), None),
                origin: WorkOrigin::Generated,
                execution_now: Timestamp::from_unix_nanos(100),
            },
        )
        .expect("the summary batch must build");
        assert_eq!(
            tracker.outstanding(),
            1,
            "the summary row's root counts while the row is in motion"
        );

        // The relay hands its consumer a share of the row, and the branch answers its own share
        // once the relay took the row, as its dispatch does.
        let consumer = summary.batch.acks[0].attached();
        summary.batch.acks[0].ack_success();
        assert_eq!(
            tracker.outstanding(),
            1,
            "the row stays counted until its consumer answers"
        );
        consumer.ack_success();
        assert_eq!(
            tracker.outstanding(),
            0,
            "the row's root resolves once its consumer answered"
        );
        assert_eq!(
            ack_map.len(),
            1,
            "the input the guest did not carry into the row stays the guest's"
        );
    }

    #[nervix_primitives::test]
    async fn wasm_zero_row_output_builds_exact_empty_destination_columns() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (_, ack_map) = wasm_input_for_values(&schema, &[10]).await;
        let outputs = validate_wasm_test_outputs(
            &schema,
            &schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                Vec::new(),
            )],
        )
        .expect("zero-row output must build");

        assert_eq!(outputs[0].batch.batch().num_rows(), 0);
        assert_eq!(outputs[0].batch.batch().num_columns(), 1);
        assert_eq!(outputs[0].batch.batch().schema(), schema.arrow_schema());
    }

    #[nervix_primitives::test]
    async fn accepted_work_wasm_route_waits_before_deciding_its_guest_output_ack() {
        let executor = single_worker_executor();
        let runtime = Runtime::with_environment(
            RuntimeEnvironment::transient(executor.clone()),
            RuntimeSettings::default(),
        )
        .assured("the test executor is valid");
        let domain = domain("accepted");
        install_unpaced_test_domain(&runtime, &domain);
        let processor = named("node");
        let mut branch = junction_branch_template("node", "incoming")
            .instantiate(
                &runtime,
                &domain,
                None,
                1,
                BranchWasmGeneration::Recorded,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .assured("the branch instantiates")
            .into_inner();
        branch
            .refresh_domain_routing()
            .assured("the domain publishes its routing");
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        let route = "INHERIT ALL WHERE input.value < 0";
        let mut output = RelayProcessorOutputNode {
            relay: named("outgoing"),
            construction: construction(route),
            flush_policy: None,
            pending: Vec::new(),
            flush_timer: BranchBufferTimer::default(),
            compiled_program: Some(offloaded_route_program(&schema, route)),
            held: super::held_batches::HeldBatchLine::detached(
                nervix_models::HeldMemoryHolder::Buffers,
            )
            .buffer(),
        };
        let (acks, completed) = AckSet::root();
        let batch = accepted_large_value_batch(acks);
        let execution_now = branch
            .domain_clock
            .snapshot()
            .assured("the clock is running")
            .now();
        let mut events = runtime.subscribe_events();
        let result = accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuSemaphore::DataPath,
            dispatch_wasm_output_route(
                WasmRouteDispatchContext {
                    branch: &mut branch,
                    node_kind: ModelKind::WasmProcessor,
                    processor: &processor,
                    arms: ErrorArmsSite::Route(0),
                    callback: WasmCallbackOutput::Process,
                    execution_now,
                },
                WasmDecodedOutputBatch {
                    batch,
                    uninitialized_columns: HashSet::default(),
                },
                &mut output,
            ),
        )
        .await
        .assured("a full class does not fail an already accepted guest output");
        assert!(
            result.is_empty(),
            "the real route filters the row after admission"
        );
        assert_eq!(completed.wait().await, AckOutcome::Ack);
        assert_no_runtime_events(&mut events).await;
    }

    #[nervix_primitives::test]
    async fn accepted_work_wasm_input_encoding_keeps_the_batch_until_data_room_frees() {
        let executor = single_worker_executor();
        let (acks, completed) = AckSet::root();
        let batch = crate::runtime::test_fixtures::accepted_wide_value_batch(acks);
        let mut next_token = 1;
        let crate::runtime::wasm_processor::WasmInput {
            envelope,
            mut ack_map,
            charge: _charge,
        } = accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuSemaphore::DataPath,
            crate::runtime::wasm_processor::wasm_envelope_from_relay_batch(
                &executor,
                &SharedRemoteAckTiming::default(),
                &batch,
                &mut next_token,
            ),
        )
        .await
        .assured("held data-path permits cannot fail an accepted guest input");
        let WasmEnvelope::Input {
            arrow_ipc_batch, ..
        } = envelope
        else {
            panic!("the input encoder constructs an input envelope");
        };
        assert!(!arrow_ipc_batch.is_empty());
        assert_eq!(ack_map.len(), 1025);
        assert_eq!(next_token, 1026);
        for (_, input) in ack_map.drain() {
            input.acks.ack_success();
        }
        assert_eq!(completed.wait().await, AckOutcome::Ack);
    }

    #[test]
    fn wasm_uninitialized_column_uses_destination_type_and_ack_row_count() {
        let input_schema = test_schema(&[("input", ParseAsType::I32)]);
        let output_schema = test_optional_schema(&[OptionalTestField {
            name: "value",
            ty: ParseAsType::I64,
            optional: true,
        }]);
        let rows = vec![
            WasmOutputRow {
                tokens: Vec::new(),
                source_token: None,
            },
            WasmOutputRow {
                tokens: Vec::new(),
                source_token: None,
            },
        ];

        let outputs = validate_wasm_test_outputs(
            &input_schema,
            &output_schema,
            &WasmAckMap::default(),
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::uninitialized()],
                rows,
            )],
        )
        .expect("uninitialized output must pass host validation");

        assert_eq!(outputs[0].batch.batch().num_rows(), 2);
        assert_eq!(
            outputs[0].batch.batch().column(0).data_type(),
            &arrow_schema::DataType::Int64
        );
        assert_eq!(outputs[0].batch.batch().column(0).null_count(), 2);
        assert!(outputs[0].uninitialized_columns.contains(&0));
    }

    #[nervix_primitives::test]
    async fn wasm_mixed_input_and_generated_columns_match_destination_schema() {
        let input_schema = test_schema(&[("value", ParseAsType::I32)]);
        let output_schema =
            test_schema(&[("value", ParseAsType::I32), ("bucket", ParseAsType::String)]);
        let (input, ack_map) = wasm_input_for_values(&input_schema, &[2, 4]).await;
        let field = output_schema.arrow_schema().field(1).clone();
        let ipc = wasm_guest_column(field, StdArc::new(StringArray::from(vec!["EVEN", "EVEN"])));
        let outputs = validate_wasm_test_outputs(
            &input_schema,
            &output_schema,
            &ack_map,
            vec![wasm_test_generated_output(
                ipc,
                vec![
                    WasmOutputColumnRef::input(0),
                    WasmOutputColumnRef::generated(0),
                ],
                wasm_input_acks(&input).rows.clone(),
            )],
        )
        .expect("mixed output must materialize");

        assert_eq!(
            outputs[0].batch.batch().schema(),
            output_schema.arrow_schema()
        );
        assert_eq!(outputs[0].batch.batch().num_rows(), 2);
    }

    #[nervix_primitives::test]
    async fn wasm_shared_generated_column_reuses_one_array_across_routes_and_fields() {
        let input_schema = test_schema(&[("value", ParseAsType::I32)]);
        let enriched_schema = test_schema(&[
            ("value", ParseAsType::I32),
            ("bucket", ParseAsType::String),
            ("bucket_copy", ParseAsType::String),
        ]);
        let audit_schema = test_schema(&[
            ("value", ParseAsType::I32),
            ("classification", ParseAsType::String),
        ]);
        let (input, ack_map) = wasm_input_for_values(&input_schema, &[2, 4]).await;
        let rows = wasm_input_acks(&input).rows.clone();
        let generated_arrow_ipc_batch = wasm_guest_column(
            enriched_schema.arrow_schema().field(1).clone(),
            StdArc::new(StringArray::from(vec!["EVEN", "EVEN"])),
        );
        let output = WasmEnvelope::output(
            generated_arrow_ipc_batch,
            vec![
                WasmRoutedOutput::new(
                    "enriched",
                    vec![
                        WasmOutputColumnRef::input(0),
                        WasmOutputColumnRef::generated(0),
                        WasmOutputColumnRef::generated(0),
                    ],
                    WasmAckSidecar {
                        rows: rows.clone(),
                        ..WasmAckSidecar::default()
                    },
                ),
                WasmRoutedOutput::new(
                    "audit",
                    vec![
                        WasmOutputColumnRef::input(0),
                        WasmOutputColumnRef::generated(0),
                    ],
                    WasmAckSidecar {
                        rows,
                        ..WasmAckSidecar::default()
                    },
                ),
            ],
        );
        let outputs = validate_wasm_test_output_groups(
            &input_schema,
            vec![("enriched", enriched_schema), ("audit", audit_schema)],
            &ack_map,
            vec![output],
        )
        .expect("shared generated output must materialize");

        let first = outputs[0].batch.batch().column(1);
        assert!(StdArc::ptr_eq(first, outputs[0].batch.batch().column(2)));
        assert!(StdArc::ptr_eq(first, outputs[1].batch.batch().column(1)));
        let input_values = outputs[0]
            .batch
            .batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("input reference must remain I32");
        assert_eq!(input_values.values().as_ref(), &[2, 4]);
    }

    #[test]
    fn wasm_generated_pool_rejects_out_of_range_and_unreferenced_columns() {
        let input_schema = test_schema(&[("input", ParseAsType::I32)]);
        let output_schema = test_schema(&[("generated", ParseAsType::String)]);
        let field = output_schema.arrow_schema().field(0).clone();
        let one_column =
            wasm_guest_column(field.clone(), StdArc::new(StringArray::from(vec!["value"])));
        let rows = vec![WasmOutputRow {
            tokens: Vec::new(),
            source_token: None,
        }];
        let out_of_range = validate_wasm_test_outputs(
            &input_schema,
            &output_schema,
            &WasmAckMap::default(),
            vec![wasm_test_generated_output(
                one_column,
                vec![WasmOutputColumnRef::generated(1)],
                rows.clone(),
            )],
        )
        .expect_err("out-of-range generated column must fail");
        assert!(matches!(
            out_of_range.current_context(),
            WasmOutputError::GeneratedColumnOutOfRange {
                column_index: 1,
                ..
            }
        ));

        let two_columns = wasm_generated_pool(
            vec![field.clone(), field],
            vec![
                StdArc::new(StringArray::from(vec!["used"])),
                StdArc::new(StringArray::from(vec!["unused"])),
            ],
        );
        let unreferenced = validate_wasm_test_outputs(
            &input_schema,
            &output_schema,
            &WasmAckMap::default(),
            vec![wasm_test_generated_output(
                two_columns,
                vec![WasmOutputColumnRef::generated(0)],
                rows,
            )],
        )
        .expect_err("unreferenced generated column must fail");
        assert!(matches!(
            unreferenced.current_context(),
            WasmOutputError::UnreferencedGeneratedColumn { column_index: 1 }
        ));
    }

    #[test]
    fn wasm_generated_pool_rejects_route_shape_type_and_row_mismatches() {
        let input_schema = test_schema(&[("input", ParseAsType::I32)]);
        let output_schema = test_schema(&[("generated", ParseAsType::String)]);
        let field = output_schema.arrow_schema().field(0).clone();
        let generated = wasm_guest_column(
            field.clone(),
            StdArc::new(StringArray::from(vec!["first", "second"])),
        );
        let one_row = vec![WasmOutputRow {
            tokens: Vec::new(),
            source_token: None,
        }];
        let row_count = validate_wasm_test_outputs(
            &input_schema,
            &output_schema,
            &WasmAckMap::default(),
            vec![wasm_test_generated_output(
                generated,
                vec![WasmOutputColumnRef::generated(0)],
                one_row.clone(),
            )],
        )
        .expect_err("generated row count must match every referencing route");
        assert!(matches!(
            row_count.current_context(),
            WasmOutputError::GeneratedColumnRowCountMismatch {
                expected: 1,
                actual: 2,
                ..
            }
        ));

        let nullable_output_schema = test_optional_schema(&[OptionalTestField {
            name: "generated",
            ty: ParseAsType::String,
            optional: true,
        }]);
        let nullability = validate_wasm_test_outputs(
            &input_schema,
            &nullable_output_schema,
            &WasmAckMap::default(),
            vec![wasm_test_generated_output(
                wasm_guest_column(field, StdArc::new(StringArray::from(vec!["value"]))),
                vec![WasmOutputColumnRef::generated(0)],
                one_row.clone(),
            )],
        )
        .expect_err("generated nullability must match the destination");
        assert!(matches!(
            nullability.current_context(),
            WasmOutputError::GeneratedColumnTypeMismatch { .. }
        ));

        let column_count = validate_wasm_test_outputs(
            &input_schema,
            &output_schema,
            &WasmAckMap::default(),
            vec![wasm_test_output(Vec::new(), one_row)],
        )
        .expect_err("routed output column count must match the destination");
        assert!(matches!(
            column_count.current_context(),
            WasmOutputError::RoutedOutputColumnCountMismatch {
                expected: 1,
                actual: 0,
                ..
            }
        ));

        let empty_group = validate_wasm_test_outputs(
            &input_schema,
            &output_schema,
            &WasmAckMap::default(),
            vec![WasmEnvelope::output(Vec::new(), Vec::new())],
        )
        .expect_err("empty output group must fail");
        assert!(matches!(
            empty_group.current_context(),
            WasmOutputError::EmptyOutputGroup { .. }
        ));
    }

    #[test]
    fn wasm_shared_generated_column_requires_each_route_to_use_the_pool_row_layout() {
        let input_schema = test_schema(&[("input", ParseAsType::I32)]);
        let first_schema = test_schema(&[("first", ParseAsType::String)]);
        let second_schema = test_schema(&[("second", ParseAsType::String)]);
        let generated = wasm_guest_column(
            first_schema.arrow_schema().field(0).clone(),
            StdArc::new(StringArray::from(vec!["one", "two"])),
        );
        let row = WasmOutputRow {
            tokens: Vec::new(),
            source_token: None,
        };
        let output = WasmEnvelope::output(
            generated,
            vec![
                WasmRoutedOutput::new(
                    "first",
                    vec![WasmOutputColumnRef::generated(0)],
                    WasmAckSidecar {
                        rows: vec![row.clone(), row.clone()],
                        ..WasmAckSidecar::default()
                    },
                ),
                WasmRoutedOutput::new(
                    "second",
                    vec![WasmOutputColumnRef::generated(0)],
                    WasmAckSidecar {
                        rows: vec![row],
                        ..WasmAckSidecar::default()
                    },
                ),
            ],
        );
        let error = validate_wasm_test_output_groups(
            &input_schema,
            vec![("first", first_schema), ("second", second_schema)],
            &WasmAckMap::default(),
            vec![output],
        )
        .expect_err("one pool cannot serve routes with different row counts");

        assert!(matches!(
            error.current_context(),
            WasmOutputError::GeneratedColumnRowCountMismatch {
                output_relay,
                expected: 1,
                actual: 2,
                ..
            } if output_relay == "second"
        ));
    }

    #[nervix_primitives::test]
    async fn wasm_routed_output_fanout_waits_for_every_downstream_ack() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (input, mut ack_map) = wasm_input_for_values(&schema, &[2]).await;
        let (root_acks, completion) = AckSet::root();
        ack_map.get_mut(&1).expect("token must exist").acks = root_acks;
        let row = wasm_input_acks(&input).rows[0].clone();
        let output = WasmEnvelope::output(
            Vec::new(),
            vec![
                WasmRoutedOutput::new(
                    "first",
                    vec![WasmOutputColumnRef::input(0)],
                    WasmAckSidecar {
                        rows: vec![row.clone()],
                        ..WasmAckSidecar::default()
                    },
                ),
                WasmRoutedOutput::new(
                    "second",
                    vec![WasmOutputColumnRef::input(0)],
                    WasmAckSidecar {
                        rows: vec![row],
                        ..WasmAckSidecar::default()
                    },
                ),
            ],
        );
        let mut outputs = validate_wasm_test_output_groups(
            &schema,
            vec![
                ("first", Arc::clone(&schema)),
                ("second", Arc::clone(&schema)),
            ],
            &ack_map,
            vec![output],
        )
        .expect("fanout output must validate");
        let mut token_use_counts = wasm_output_token_use_counts(&outputs);

        let first = outputs.remove(0);
        let first = relay_batch_from_wasm_output(
            &None,
            first.schema,
            first.batch,
            first.acks.rows,
            HashSet::default(),
            WasmOutputAttributionContext {
                ack_map: &mut ack_map,
                token_use_counts: &mut token_use_counts,
                result_roots: &detached_result_roots(),
                origin: WorkOrigin::Accepted,
                execution_now: Timestamp::from_unix_nanos(100),
            },
        )
        .expect("first routed batch must build");
        let completion_task = nervix_primitives::task::spawn(completion.wait());
        first.batch.acks[0].ack_success();
        nervix_primitives::task::yield_now().await;
        assert!(
            !completion_task.is_finished(),
            "the first downstream ACK must not complete the fanned-out input"
        );

        let second = outputs.remove(0);
        let second = relay_batch_from_wasm_output(
            &None,
            second.schema,
            second.batch,
            second.acks.rows,
            HashSet::default(),
            WasmOutputAttributionContext {
                ack_map: &mut ack_map,
                token_use_counts: &mut token_use_counts,
                result_roots: &detached_result_roots(),
                origin: WorkOrigin::Accepted,
                execution_now: Timestamp::from_unix_nanos(100),
            },
        )
        .expect("second routed batch must build");
        second.batch.acks[0].ack_success();
        let outcome = timeout(Duration::from_millis(50), completion_task)
            .await
            .expect("the final downstream ACK must complete the input")
            .expect("ACK completion task must not panic");
        assert_eq!(outcome, AckOutcome::Ack);
    }

    #[nervix_primitives::test]
    async fn failed_wasm_route_leaves_a_deferred_callback_input_pending() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (input, mut ack_map) = wasm_input_for_values(&schema, &[10, 20]).await;
        let (sent_acks, sent_completion) = AckSet::root();
        let (deferred_acks, deferred_completion) = AckSet::root();
        ack_map
            .get_mut(&1)
            .assured("the input fixture creates the first token")
            .acks = sent_acks;
        ack_map
            .get_mut(&2)
            .assured("the input fixture creates the second token")
            .acks = deferred_acks.clone();
        let output = wasm_test_output(
            vec![WasmOutputColumnRef::input(0)],
            vec![wasm_input_acks(&input).rows[0].clone()],
        );

        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let mut template = junction_branch_template("node", "incoming");
        let processor_name = named::<ModelName>("node");
        let processor = template
            .processors
            .get_mut(&processor_name)
            .assured("the junction fixture creates its named processor");
        processor.operation = RelayProcessorOperationTemplate::Junction {
            output_routes: RelayProcessorOutputsTemplate {
                routes: vec![RelayProcessorOutputTemplate {
                    output_relay: named("output"),
                    construction: nervix_models::RouteConstruction::default(),
                    flush_policy: None,
                    compiled_program: None,
                }],
            },
        };
        let mut branch = template
            .instantiate(
                &runtime,
                &domain,
                None,
                1,
                BranchWasmGeneration::Recorded,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .assured("the fixture's junction and domain are valid")
            .into_inner();
        let routing = runtime
            .inner
            .domain_routings
            .get(&domain)
            .assured("the installed test domain publishes routing")
            .clone();
        routing.store(StdArc::new(DomainRoutingSnapshot {
            relay_schemas: [(named("output"), schema.clone())].into_iter().collect(),
            ..DomainRoutingSnapshot::default()
        }));
        branch
            .refresh_domain_routing()
            .assured("the fixture publishes the output relay's schema");
        let mut processor = branch
            .processors
            .remove(&processor_name)
            .assured("the instantiated junction branch holds its processor");
        let output_schemas = vec![(named("output"), schema.clone())];
        let module = WasmBranchModule {
            processor: processor_name.clone(),
            branch: None,
            lifetime: nervix_branches::BranchLifetime::new(None),
            resource: ResourceId::new(domain.clone(), named("guest"), 1),
            file: "guest.wasm".to_string(),
        };
        let execution_now = branch
            .domain_clock
            .snapshot()
            .assured("the installed unpaced domain has a running clock")
            .now();
        let mut holds = WasmCallbackHolds::default();
        let result_roots = detached_result_roots();
        let dispatched = dispatch_wasm_output_envelopes(
            WasmOutputContext {
                branch: &mut branch,
                node_kind: ModelKind::WasmProcessor,
                processor: &processor_name,
                output_routes: processor.operation.output_routes_mut(),
                input_schema: &schema,
                output_schemas: &output_schemas,
                key: &None,
                module: &module,
                callback: WasmCallbackOutput::Process,
                result_roots: &result_roots,
                origin: WorkOrigin::Accepted,
                execution_now,
            },
            vec![output],
            &mut ack_map,
            &mut holds,
        )
        .await;
        assert!(
            matches!(dispatched, WasmOutputDispatch::Dispatched),
            "the callback reports a relay refusal as a row failure: {dispatched:?}"
        );

        assert!(matches!(sent_completion.wait().await, AckOutcome::NoAck(_)));
        let deferred_task = nervix_primitives::task::spawn(deferred_completion.wait());
        nervix_primitives::task::yield_now().await;
        assert!(
            !deferred_task.is_finished(),
            "an input saved from an earlier callback has no output in this failed callback"
        );
        deferred_acks.ack_success();
        assert_eq!(
            deferred_task
                .await
                .assured("the deferred completion task was spawned above"),
            AckOutcome::Ack
        );
    }

    #[nervix_primitives::test]
    async fn wasm_guest_generated_rows_use_execution_time_without_replacing_source_metadata() {
        let input_schema = test_schema(&[("input_value", ParseAsType::I32)]);
        let output_schema = test_schema(&[("value", ParseAsType::I32)]);
        let ipc = wasm_guest_column(
            output_schema.arrow_schema().field(0).clone(),
            StdArc::new(Int32Array::from(vec![42])),
        );
        let mut outputs = validate_wasm_test_outputs(
            &input_schema,
            &output_schema,
            &WasmAckMap::default(),
            vec![wasm_test_generated_output(
                ipc,
                vec![WasmOutputColumnRef::generated(0)],
                vec![WasmOutputRow {
                    tokens: Vec::new(),
                    source_token: None,
                }],
            )],
        )
        .expect("fully generated output rows may omit a source token");

        assert_eq!(outputs[0].batch.batch().num_rows(), 1);

        let execution_now = Timestamp::from_unix_nanos(946_684_800_000_000_000);
        let mut ack_map = WasmAckMap::default();
        let mut token_use_counts = wasm_output_token_use_counts(&outputs);
        let output = outputs.remove(0);
        let generated = relay_batch_from_wasm_output(
            &None,
            output.schema,
            output.batch,
            output.acks.rows,
            output.uninitialized_columns,
            WasmOutputAttributionContext {
                ack_map: &mut ack_map,
                token_use_counts: &mut token_use_counts,
                result_roots: &detached_result_roots(),
                origin: WorkOrigin::Accepted,
                execution_now,
            },
        )
        .expect("generated output must build a relay batch");
        assert_eq!(
            generated
                .batch
                .metadata
                .row(0)
                .expect("the output has one row")
                .ingested_at_low_watermark(),
            execution_now
        );
        assert_eq!(
            generated
                .batch
                .metadata
                .row(0)
                .expect("the output has one row")
                .ingested_at_high_watermark(),
            execution_now
        );

        let source_time = Timestamp::from_unix_nanos(123);
        let source_record = test_runtime_row([("value".to_string(), RuntimeValue::I32(7))])
            .with_ingested_at_watermarks(source_time);
        let (input, mut ack_map) =
            wasm_input_for_records(&output_schema, vec![source_record]).await;
        let mut outputs = validate_wasm_test_outputs(
            &output_schema,
            &output_schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::input(0)],
                wasm_input_acks(&input).rows.clone(),
            )],
        )
        .expect("source-backed output must validate");
        let mut token_use_counts = wasm_output_token_use_counts(&outputs);
        let output = outputs.remove(0);
        let forwarded = relay_batch_from_wasm_output(
            &None,
            output.schema,
            output.batch,
            output.acks.rows,
            output.uninitialized_columns,
            WasmOutputAttributionContext {
                ack_map: &mut ack_map,
                token_use_counts: &mut token_use_counts,
                result_roots: &detached_result_roots(),
                origin: WorkOrigin::Accepted,
                execution_now,
            },
        )
        .expect("source-backed output must build a relay batch");
        assert_eq!(
            forwarded
                .batch
                .metadata
                .row(0)
                .expect("the output has one row")
                .ingested_at_low_watermark(),
            source_time
        );
        assert_eq!(
            forwarded
                .batch
                .metadata
                .row(0)
                .expect("the output has one row")
                .ingested_at_high_watermark(),
            source_time
        );
    }

    #[nervix_primitives::test]
    async fn wasm_generated_arrow_contract_rejects_invalid_stream_shapes_and_schema() {
        let input_schema = test_schema(&[("value", ParseAsType::I32)]);
        let output_schema = test_schema(&[("value", ParseAsType::I32)]);
        let (input, ack_map) = wasm_input_for_values(&input_schema, &[2]).await;
        let rows = wasm_input_acks(&input).rows.clone();
        let destination_field = output_schema.arrow_schema().field(0).clone();
        let validate_ipc = |ipc| {
            validate_wasm_test_outputs(
                &input_schema,
                &output_schema,
                &ack_map,
                vec![wasm_test_generated_output(
                    ipc,
                    vec![WasmOutputColumnRef::generated(0)],
                    rows.clone(),
                )],
            )
        };

        let empty =
            validate_ipc(Vec::new()).expect_err("generated reference without a pool must fail");
        assert!(matches!(
            empty.current_context(),
            WasmOutputError::GeneratedColumnOutOfRange { .. }
        ));

        let empty_schema = StdArc::new(ArrowSchema::empty());
        let zero_fields = wasm_guest_stream(
            empty_schema.clone(),
            &[RecordBatch::new_empty(empty_schema)],
        );
        let zero_fields = validate_ipc(zero_fields).expect_err("zero fields must fail");
        assert!(matches!(
            zero_fields.current_context(),
            WasmOutputError::InvalidGeneratedArrowIpc { .. }
        ));

        let named_field_schema = StdArc::new(ArrowSchema::new(vec![destination_field.clone()]));
        let named_field_batch = RecordBatch::try_new(
            named_field_schema.clone(),
            vec![StdArc::new(Int32Array::from(vec![2]))],
        )
        .expect("named field batch must build");
        let named_field = validate_ipc(wasm_guest_stream(named_field_schema, &[named_field_batch]))
            .expect_err("generated field names must be empty");
        assert!(matches!(
            named_field.current_context(),
            WasmOutputError::InvalidGeneratedArrowIpc { .. }
        ));

        let one_field_schema = StdArc::new(ArrowSchema::new(vec![
            destination_field.clone().with_name(""),
        ]));
        let no_batches = validate_ipc(wasm_guest_stream(one_field_schema.clone(), &[]))
            .expect_err("missing guest record batch must fail");
        assert!(matches!(
            no_batches.current_context(),
            WasmOutputError::GeneratedRecordBatchCount { actual: 0 }
        ));
        let one_batch = RecordBatch::try_new(
            one_field_schema.clone(),
            vec![StdArc::new(Int32Array::from(vec![2]))],
        )
        .expect("one-field batch must build");
        let multiple_batches = validate_ipc(wasm_guest_stream(
            one_field_schema,
            &[one_batch.clone(), one_batch],
        ))
        .expect_err("multiple guest batches must fail");
        assert!(matches!(
            multiple_batches.current_context(),
            WasmOutputError::GeneratedRecordBatchCount { actual: 2 }
        ));

        let mismatched_field = validate_ipc(wasm_guest_column(
            arrow_schema::Field::new("ignored", arrow_schema::DataType::Utf8, false),
            StdArc::new(StringArray::from(vec!["wrong type"])),
        ))
        .expect_err("guest field mismatch must fail");
        assert!(matches!(
            mismatched_field.current_context(),
            WasmOutputError::GeneratedColumnTypeMismatch { .. }
        ));

        let row_count = validate_ipc(wasm_guest_column(
            destination_field.clone(),
            StdArc::new(Int32Array::from(vec![2, 4])),
        ))
        .expect_err("guest row-count mismatch must fail");
        assert!(matches!(
            row_count.current_context(),
            WasmOutputError::GeneratedColumnRowCountMismatch { .. }
        ));

        let mut trailing_ipc =
            wasm_guest_column(destination_field, StdArc::new(Int32Array::from(vec![2])));
        trailing_ipc.push(0);
        let trailing = validate_ipc(trailing_ipc).expect_err("trailing guest IPC must fail");
        assert!(matches!(
            trailing.current_context(),
            WasmOutputError::InvalidGeneratedArrowIpc { .. }
        ));
    }

    #[nervix_primitives::test]
    async fn wasm_input_reference_validation_rejects_invalid_mapping_and_source_tokens() {
        let input_schema = test_schema(&[("value", ParseAsType::I32)]);
        let renamed_schema = test_schema(&[("renamed_value", ParseAsType::I32)]);
        let string_schema = test_schema(&[("value", ParseAsType::String)]);
        let nullable_schema = test_optional_schema(&[OptionalTestField {
            name: "value",
            ty: ParseAsType::I32,
            optional: true,
        }]);
        let (input, ack_map) = wasm_input_for_values(&input_schema, &[10]).await;
        let rows = wasm_input_acks(&input).rows.clone();

        validate_wasm_test_outputs(
            &input_schema,
            &renamed_schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                rows.clone(),
            )],
        )
        .expect("explicit input references may rename fields");

        let out_of_range = validate_wasm_test_outputs(
            &input_schema,
            &input_schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 9 }],
                rows.clone(),
            )],
        )
        .expect_err("out-of-range input column must fail");
        assert!(matches!(
            out_of_range.current_context(),
            WasmOutputError::InputColumnOutOfRange { .. }
        ));

        let type_mismatch = validate_wasm_test_outputs(
            &input_schema,
            &string_schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                rows.clone(),
            )],
        )
        .expect_err("input type mismatch must fail");
        assert!(matches!(
            type_mismatch.current_context(),
            WasmOutputError::InputColumnTypeMismatch { .. }
        ));

        let nullability_mismatch = validate_wasm_test_outputs(
            &input_schema,
            &nullable_schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                rows.clone(),
            )],
        )
        .expect_err("input nullability mismatch must fail");
        assert!(matches!(
            nullability_mismatch.current_context(),
            WasmOutputError::InputColumnTypeMismatch { .. }
        ));

        let mut missing_source = rows.clone();
        missing_source[0].source_token = None;
        let missing = validate_wasm_test_outputs(
            &input_schema,
            &input_schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                missing_source,
            )],
        )
        .expect_err("missing source token must fail");
        assert!(matches!(
            missing.current_context(),
            WasmOutputError::MissingSourceToken { .. }
        ));

        let mut unknown_source = rows.clone();
        unknown_source[0].tokens = vec![WasmAckToken(99)];
        unknown_source[0].source_token = Some(WasmAckToken(99));
        let unknown = validate_wasm_test_outputs(
            &input_schema,
            &input_schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                unknown_source,
            )],
        )
        .expect_err("unknown source token must fail");
        assert!(matches!(
            unknown.current_context(),
            WasmOutputError::UnknownSourceToken { .. }
        ));

        let mut not_carried = rows;
        not_carried[0].tokens.clear();
        let not_carried = validate_wasm_test_outputs(
            &input_schema,
            &input_schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                not_carried,
            )],
        )
        .expect_err("source token outside lineage must fail");
        assert!(matches!(
            not_carried.current_context(),
            WasmOutputError::SourceTokenNotCarried { .. }
        ));
    }

    #[nervix_primitives::test]
    async fn wasm_callback_rejects_tokens_that_are_both_carried_and_terminal() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (input, ack_map) = wasm_input_for_values(&schema, &[10]).await;
        let output = WasmEnvelope::output(
            Vec::new(),
            vec![WasmRoutedOutput::new(
                "output",
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                WasmAckSidecar {
                    rows: wasm_input_acks(&input).rows.clone(),
                    acked: vec![WasmAckTokenSet {
                        tokens: vec![WasmAckToken(1)],
                    }],
                    nacked: Vec::new(),
                    message_errors: Vec::new(),
                },
            )],
        );

        let error = validate_wasm_test_outputs(&schema, &schema, &ack_map, vec![output])
            .expect_err("one token cannot be carried and terminally completed");
        assert!(matches!(
            error.current_context(),
            WasmOutputError::InvalidTokenDecision { token: 1, .. }
        ));

        let duplicate_terminal = WasmEnvelope::output(
            Vec::new(),
            vec![
                WasmRoutedOutput::new(
                    "output",
                    vec![WasmOutputColumnRef::Input { column_index: 0 }],
                    WasmAckSidecar {
                        rows: Vec::new(),
                        acked: vec![WasmAckTokenSet {
                            tokens: vec![WasmAckToken(1)],
                        }],
                        nacked: Vec::new(),
                        message_errors: Vec::new(),
                    },
                ),
                WasmRoutedOutput::new(
                    "output",
                    vec![WasmOutputColumnRef::Input { column_index: 0 }],
                    WasmAckSidecar {
                        rows: Vec::new(),
                        acked: Vec::new(),
                        nacked: vec![nervix_wasm::WasmNackSet {
                            tokens: vec![WasmAckToken(1)],
                            reason: "rejected".to_string(),
                        }],
                        message_errors: Vec::new(),
                    },
                ),
            ],
        );
        let error =
            validate_wasm_test_outputs(&schema, &schema, &ack_map, vec![duplicate_terminal])
                .expect_err("one token cannot receive multiple terminal decisions");
        assert!(matches!(
            error.current_context(),
            WasmOutputError::InvalidTokenDecision { token: 1, .. }
        ));
    }

    #[nervix_primitives::test]
    async fn wasm_reference_to_terminally_removed_or_other_branch_token_is_rejected() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (input, _) = wasm_input_for_values(&schema, &[10]).await;
        let empty_ack_map = WasmAckMap::default();

        let error = validate_wasm_test_outputs(
            &schema,
            &schema,
            &empty_ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                wasm_input_acks(&input).rows.clone(),
            )],
        )
        .expect_err("a token outside the current live branch map must fail");
        assert!(matches!(
            error.current_context(),
            WasmOutputError::UnknownSourceToken { token: 1, .. }
        ));
    }

    #[nervix_primitives::test]
    async fn wasm_callback_validation_is_all_or_nothing_for_terminal_decisions() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (input, mut ack_map) = wasm_input_for_values(&schema, &[10]).await;
        let (acks, completion) = AckSet::root();
        ack_map.get_mut(&1).expect("token must exist").acks = acks;
        let output_group = WasmEnvelope::output(
            Vec::new(),
            vec![
                WasmRoutedOutput::new(
                    "output",
                    vec![WasmOutputColumnRef::Input { column_index: 0 }],
                    WasmAckSidecar {
                        rows: Vec::new(),
                        acked: vec![WasmAckTokenSet {
                            tokens: vec![WasmAckToken(1)],
                        }],
                        nacked: Vec::new(),
                        message_errors: Vec::new(),
                    },
                ),
                WasmRoutedOutput::new(
                    "output",
                    Vec::new(),
                    WasmAckSidecar {
                        rows: wasm_input_acks(&input).rows.clone(),
                        ..WasmAckSidecar::default()
                    },
                ),
            ],
        );

        let rejection = validate_wasm_test_outputs(&schema, &schema, &ack_map, vec![output_group])
            .expect_err("later malformed output must reject the whole callback");
        assert!(matches!(
            rejection.current_context(),
            WasmOutputError::InvalidTokenDecision {
                token: 1,
                defect: WasmTokenDecisionDefect::CarriedAndTerminal,
            }
        ));
        assert!(
            timeout(Duration::from_millis(50), completion.wait())
                .await
                .is_err(),
            "validation must not apply an earlier terminal ACK"
        );
    }

    fn wasm_routed_test_output(output_relay: &str, acks: WasmAckSidecar) -> WasmEnvelope {
        WasmEnvelope::output(
            Vec::new(),
            vec![WasmRoutedOutput::new(
                output_relay,
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                acks,
            )],
        )
    }

    fn wasm_rows_carrying(tokens: Vec<WasmAckToken>) -> WasmAckSidecar {
        WasmAckSidecar {
            rows: vec![WasmOutputRow {
                tokens,
                source_token: None,
            }],
            acked: Vec::new(),
            nacked: Vec::new(),
            message_errors: Vec::new(),
        }
    }

    /// A callback whose output cannot be applied is refused with the defect that makes it so.
    #[nervix_primitives::test]
    async fn wasm_output_validation_names_each_token_and_route_defect() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (input, ack_map) = wasm_input_for_values(&schema, &[10]).await;
        let carried_rows = wasm_input_acks(&input).rows.clone();

        let not_output = validate_wasm_test_outputs(&schema, &schema, &ack_map, vec![input])
            .expect_err("an input envelope is not a callback's output");
        assert!(matches!(
            not_output.current_context(),
            WasmOutputError::UnexpectedEnvelopeKind { envelope_index: 0 }
        ));

        let unknown_carried = validate_wasm_test_outputs(
            &schema,
            &schema,
            &ack_map,
            vec![wasm_routed_test_output(
                "output",
                wasm_rows_carrying(vec![WasmAckToken(99)]),
            )],
        )
        .expect_err("a row cannot carry a token the branch does not hold");
        assert!(matches!(
            unknown_carried.current_context(),
            WasmOutputError::InvalidTokenDecision {
                token: 99,
                defect: WasmTokenDecisionDefect::UnknownCarried,
            }
        ));

        let repeated = validate_wasm_test_outputs(
            &schema,
            &schema,
            &ack_map,
            vec![wasm_routed_test_output(
                "output",
                wasm_rows_carrying(vec![WasmAckToken(1), WasmAckToken(1)]),
            )],
        )
        .expect_err("a row cannot carry one token twice");
        assert!(matches!(
            repeated.current_context(),
            WasmOutputError::InvalidTokenDecision {
                token: 1,
                defect: WasmTokenDecisionDefect::RepeatedInRow,
            }
        ));

        let unknown_terminal = validate_wasm_test_outputs(
            &schema,
            &schema,
            &ack_map,
            vec![wasm_routed_test_output(
                "output",
                WasmAckSidecar {
                    rows: Vec::new(),
                    acked: vec![WasmAckTokenSet {
                        tokens: vec![WasmAckToken(99)],
                    }],
                    nacked: Vec::new(),
                    message_errors: Vec::new(),
                },
            )],
        )
        .expect_err("a callback cannot acknowledge a token the branch does not hold");
        assert_eq!(
            unknown_terminal.current_context().to_string(),
            "invalid WASM token decision for token 99: terminal ACK token is unknown to this \
             branch"
        );

        for output_relay in ["not a relay", "elsewhere"] {
            let unknown_relay = validate_wasm_test_outputs(
                &schema,
                &schema,
                &ack_map,
                vec![wasm_routed_test_output(
                    output_relay,
                    WasmAckSidecar {
                        rows: carried_rows.clone(),
                        acked: Vec::new(),
                        nacked: Vec::new(),
                        message_errors: Vec::new(),
                    },
                )],
            )
            .expect_err("a callback cannot route output to a relay its processor does not write");
            let WasmOutputError::UnknownOutputRelay {
                output_relay: refused,
            } = unknown_relay.current_context()
            else {
                panic!(
                    "an unknown output relay must be named, got {:?}",
                    unknown_relay.current_context()
                );
            };
            assert_eq!(refused, output_relay);
        }
    }
}

#[cfg(test)]
#[path = "wasm_output_properties.rs"]
mod properties;
