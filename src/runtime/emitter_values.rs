//! The host projection every row emitter writes from.
//!
//! Layer: data plane.
//! - **Owns.** Binding one emitter's lowered `VALUES` mapping once, evaluating it once per batch
//!   into an Arrow batch of mapped columns, the rows each batch still has to write, handing a row
//!   emitter every run of successive projected batches of one source relay and branch in one
//!   write, and handing a row request emitter each projected batch to prepare requests from, whose
//!   prepared requests the emitter retains and hands back until the emitter answers for them.
//! - **Depends on.** The VM's compile and execute API, Arrow batches, the connector contract's row
//!   emitter, row request emitter and mapped-carrier value types, and the retained payloads and checked
//!   answers a write is resolved through.
//! - **Must not know.** Which external system consumes the mapped rows, how it divides a write into
//!   requests, or how it encodes them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use async_trait::async_trait;
use error_stack::ResultExt as _;
use nervix_connector::{
    EmitterLifecycle, EmitterRecordAcknowledgements, EmitterRecordPosition, MappedEmitterCarrier,
    MappedEmitterRows, RowEmitter, RowRequestEmitter,
};

use super::{
    emitter_store_values::StoreValueChecks, internal_batch_payloads::PreparedContent as _, *,
};

/// Why an emitter's `VALUES` mapping did not compile. The VM's own failure is beneath, and the
/// emitter that starts the emitter names itself and its domain in the contexts above.
#[derive(Debug, Error)]
pub(in crate::runtime) enum MappedValuesError {
    #[error("the {label} VALUES of emitter '{emitter}' failed type inference")]
    TypeInference {
        label: &'static str,
        emitter: EmitterName,
    },
    #[error("the {label} VALUES of emitter '{emitter}' have invalid message-error metadata")]
    ErrorSites {
        label: &'static str,
        emitter: EmitterName,
    },
    #[error("the {label} VALUES of emitter '{emitter}' did not compile")]
    Compile {
        label: &'static str,
        emitter: EmitterName,
    },
    #[error(
        "the {label} VALUES of emitter '{emitter}' produced {produced} columns for {mapped} \
         mappings"
    )]
    ColumnCount {
        label: &'static str,
        emitter: EmitterName,
        produced: usize,
        mapped: usize,
    },
}

/// A row emitter and the host projection whose mapped columns it writes.
///
/// The mapping is evaluated here, once per batch, so the emitter receives Arrow columns and the rows
/// it must write and never learns what produced them.
pub(in crate::runtime) struct MappedRowEmitter {
    connector: Box<dyn RowEmitter>,
    projection: MappedValuesProjection,
}

impl MappedRowEmitter {
    pub(in crate::runtime) fn new(
        connector: Box<dyn RowEmitter>,
        projection: MappedValuesProjection,
    ) -> Self {
        Self {
            connector,
            projection,
        }
    }
}

#[async_trait]
impl EmitterConnector for MappedRowEmitter {
    fn lifecycle(&self) -> &dyn EmitterLifecycle {
        &*self.connector
    }

    fn lifecycle_mut(&mut self) -> &mut dyn EmitterLifecycle {
        &mut *self.connector
    }

    /// Writes every buffered batch, projecting each once and handing the emitter each run of
    /// successive batches of one source relay and branch in one call.
    ///
    /// A row emitter answers for each mapped row by its position, so a row it left unresolved is
    /// projected again by the next attempt and nothing is retained between attempts.
    async fn publish_batches(
        &mut self,
        context: &EmitterConnectorContext,
        publication: EmitterPublication<'_>,
    ) -> EmitterRuntimeResult<()> {
        let EmitterPublication { batches, .. } = publication;
        let acknowledgements = match self.connector.retains_acknowledgements() {
            true => DeliveredAcknowledgements::Connector,
            false => DeliveredAcknowledgements::Host,
        };
        let mut open_run: Option<ProjectedRun> = None;
        for batch_index in 0..batches.len() {
            nervix_primitives::task::consume_budget().await;
            let (source, mut projected) = {
                let batch = &batches[batch_index];
                let pending_rows = batch.pending_record_rows();
                // A batch whose rows a previous attempt already delivered has nothing left to map.
                if pending_rows.is_empty() {
                    continue;
                }
                let source = CarrierSource {
                    relay: batch.source_relay().clone(),
                    branch: batch.relay_batch().key.clone(),
                };
                let projected = self
                    .projection
                    .project(
                        context.runtime.executor(),
                        &context.remote_ack_timing,
                        batch_index,
                        batch.relay_batch(),
                        batch.execution_now(),
                        &pending_rows,
                    )
                    .await?;
                (source, projected)
            };
            let rejected = projected.take_rejected();
            finish_rejected_records(context, batches, rejected, MessageErrorOperation::Values)
                .await?;
            if projected.is_empty() {
                continue;
            }
            // One write never spans source relays or branches, so a batch of another one writes
            // what the open run holds first.
            let run = match open_run.take() {
                Some(mut run) if run.source == source => {
                    run.carriers.push(projected);
                    run
                }
                Some(run) => {
                    self.publish_run(context, batches, run, acknowledgements)
                        .await?;
                    ProjectedRun::open(source, projected)
                }
                None => ProjectedRun::open(source, projected),
            };
            open_run = Some(run);
        }
        match open_run {
            Some(run) => {
                self.publish_run(context, batches, run, acknowledgements)
                    .await
            }
            None => Ok(()),
        }
    }
}

impl MappedRowEmitter {
    /// Hands the emitter one write of every carrier in `run`, then applies its answers.
    async fn publish_run(
        &mut self,
        context: &EmitterConnectorContext,
        batches: &mut [EmitterPublishBatch],
        run: ProjectedRun,
        acknowledgements: DeliveredAcknowledgements,
    ) -> EmitterRuntimeResult<()> {
        let mut carriers = Vec::with_capacity(run.carriers.len());
        let mut rows = 0_usize;
        for projected in &run.carriers {
            // An emitter that resolves acknowledgements on its own commit boundary takes the ones its
            // write carries, so the host stops owning them the moment the write accepts the rows.
            let retained = match acknowledgements {
                DeliveredAcknowledgements::Connector => {
                    let batch = &batches[projected.batch_index];
                    Some(EmitterRecordAcknowledgements::new(
                        batch.acks_for_rows(projected.selected_rows()),
                    ))
                }
                DeliveredAcknowledgements::Host => None,
            };
            rows = rows
                .checked_add(projected.selected_rows().len())
                .assured("the rows of one write are held in memory");
            carriers.push(projected.emitter_carrier(retained));
        }
        let write = MappedEmitterRows {
            target_columns: self.projection.target_columns(),
            carriers,
        };
        let outcome = {
            let mut in_flight = context.interactions.work();
            in_flight.set(crate::metrics::EmitterWorkKind::InFlight, rows.arch_into());
            self.connector.publish(write).await
        };
        let outcome = context.received_outcome(self.connector.kind().connector(), rows, outcome);
        RowAnswers::of_rows(outcome, context.lost_in_flight)?
            .apply(context, batches, acknowledgements)
            .await
    }
}

/// The source relay and branch a buffered batch came from, which every batch of one write
/// shares. A relay has one fixed named parametrization, so the relay and the concrete key
/// together identify the exact branch.
#[derive(PartialEq)]
struct CarrierSource {
    relay: RelayName,
    branch: Option<BranchKey>,
}

/// Successive projected batches of one source relay and branch, which one write carries.
struct ProjectedRun {
    source: CarrierSource,
    carriers: Vec<ProjectedValueRows>,
}

impl ProjectedRun {
    fn open(source: CarrierSource, first: ProjectedValueRows) -> Self {
        Self {
            source,
            carriers: vec![first],
        }
    }
}

/// A row request emitter and the host projection whose mapped columns it prepares requests from.
///
/// The mapping is evaluated here, once per batch, and the emitter prepares each request once. The
/// emitter retains every prepared request with the rows it carries until the emitter answers for it,
/// so a request whose outcome the emitter did not learn is sent again exactly as it was prepared,
/// and its rows are never mapped or prepared again.
pub(in crate::runtime) struct MappedRequestEmitter {
    connector: Box<dyn RowRequestEmitter>,
    projection: MappedValuesProjection,
}

impl MappedRequestEmitter {
    pub(in crate::runtime) fn new(
        connector: Box<dyn RowRequestEmitter>,
        projection: MappedValuesProjection,
    ) -> Self {
        Self {
            connector,
            projection,
        }
    }
}

#[async_trait]
impl EmitterConnector for MappedRequestEmitter {
    fn lifecycle(&self) -> &dyn EmitterLifecycle {
        &*self.connector
    }

    fn lifecycle_mut(&mut self) -> &mut dyn EmitterLifecycle {
        &mut *self.connector
    }

    /// Prepares requests from every row no retained request carries yet, one projection and one
    /// preparation per batch, and sends every retained request in one write: the ones earlier
    /// attempts prepared and the emitter left unanswered, exactly as they were first sent, followed by
    /// the ones prepared now.
    async fn publish_batches(
        &mut self,
        context: &EmitterConnectorContext,
        publication: EmitterPublication<'_>,
    ) -> EmitterRuntimeResult<()> {
        let EmitterPublication {
            batches,
            row_requests,
            ..
        } = publication;
        row_requests.report_unavailable(context, batches).await?;
        for batch_index in 0..batches.len() {
            nervix_primitives::task::consume_budget().await;
            let mut projected = {
                let batch = &batches[batch_index];
                let pending_rows = batch.pending_record_rows();
                // A batch whose rows retained requests carry, or an earlier attempt resolved, has
                // nothing left to prepare.
                if pending_rows.is_empty() {
                    continue;
                }
                self.projection
                    .project(
                        context.runtime.executor(),
                        &context.remote_ack_timing,
                        batch_index,
                        batch.relay_batch(),
                        batch.execution_now(),
                        &pending_rows,
                    )
                    .await?
            };
            let rejected = projected.take_rejected();
            finish_rejected_records(context, batches, rejected, MessageErrorOperation::Values)
                .await?;
            if projected.is_empty() {
                continue;
            }
            // The host checks and retains what the emitter prepared batch by batch, so each
            // preparation is handed exactly one carrier.
            let carrier = projected.emitter_carrier(None);
            let occurred_at = carrier.occurred_at;
            let rows = MappedEmitterRows {
                target_columns: self.projection.target_columns(),
                carriers: vec![carrier],
            };
            let preparation = self
                .connector
                .prepare(rows)
                .await
                .map_err(emitter_publish_failure)?;
            let checked = CheckedPreparation::check(
                preparation,
                batch_index,
                projected.selected_rows(),
                occurred_at,
            )?;
            for request in checked.requests {
                let messages = request.members.len().arch_into();
                let bytes = request.content.prepared_bytes().arch_into();
                row_requests.retain(request, batches)?;
                context.interactions.record_payload(messages, bytes, bytes);
            }
            finish_rejected_records(
                context,
                batches,
                checked.rejected,
                MessageErrorOperation::Publish,
            )
            .await?;
        }
        // A write that divides a request ends at it, and its parts and the requests after it are
        // sent at once, in the next write. A part carries fewer rows than the request it came
        // from, so the writes end.
        loop {
            nervix_primitives::task::consume_budget().await;
            if row_requests.is_empty() {
                return Ok(());
            }
            let PreparedWrite { records, payloads } = row_requests.next_write();
            let request_count = records.len();
            let outcome = self.connector.publish(records).await;
            let outcome = context.received_row_request_outcome(
                self.connector.kind().connector(),
                request_count,
                outcome,
            );
            let RowRequestAnswers {
                answers,
                continue_writing,
            } = row_requests.row_request_answers(
                batches,
                payloads,
                outcome,
                context.lost_in_flight,
            )?;
            answers
                .apply(context, batches, DeliveredAcknowledgements::Host)
                .await?;
            row_requests.report_unavailable(context, batches).await?;
            if !continue_writing {
                return Ok(());
            }
        }
    }
}

pub(in crate::runtime) struct CompiledSqlValuesProgram {
    program: Arc<VmCompiledProgram>,
    label: &'static str,
    error_sites: CompiledMessageErrorSites,
}

impl CompiledSqlValuesProgram {
    fn structured_side_error(
        &self,
        execution_now: Timestamp,
        reason: String,
        span: VmSpan,
    ) -> RaisedMessageError<RejectedErrorClass> {
        let site = self.error_sites.get(&span);
        let operation = match site {
            Some(site) => site.operation,
            None => MessageErrorOperation::Values,
        };
        raised_message_error(
            execution_now,
            RejectedErrorClass::Evaluation,
            reason,
            operation,
            site.and_then(|site| site.operation_index),
            site.map(|site| site.fields.iter().cloned())
                .into_iter()
                .flatten(),
        )
    }
}

fn compile_sql_values_program(
    emitter: &EmitterName,
    mapping: &MappedValuesPlan,
    input_schema: StdArc<arrow_schema::Schema>,
    input_sensitivity: VmSchemaSensitivity,
    udfs: Option<&UdfExecutor>,
    vm_settings: nervix_vm::VmSettings,
) -> error_stack::Result<CompiledSqlValuesProgram, MappedValuesError> {
    let MappedValuesPlan {
        label,
        columns,
        program: parsed,
        encodings: _,
    } = mapping;
    let label = *label;
    let namespace = mapping.namespace();
    let empty_emitter_schema =
        StdArc::new(arrow_schema::Schema::new(Vec::<arrow_schema::Field>::new()));
    let infer_bindings = vec![
        VmCompileBinding::writeonly(namespace, empty_emitter_schema),
        VmCompileBinding::readonly("input", input_schema.clone()),
        VmCompileBinding::readonly("message", input_schema.clone()),
    ];
    let inferred_fields = infer_vm_set_expr_types_for_bindings_with_udfs(
        parsed,
        infer_bindings,
        runtime_udf_signatures(udfs),
    )
    .change_context_lazy(|| MappedValuesError::TypeInference {
        label,
        emitter: emitter.clone(),
    })?;
    let output_schema = StdArc::new(arrow_schema::Schema::new(
        inferred_fields
            .into_iter()
            .map(|inferred| {
                arrow_schema::Field::new(inferred.field, inferred.data_type, inferred.nullable)
            })
            .collect::<Vec<_>>(),
    ));
    // The registry refused every mapping whose value is sensitive unless it leaks it, and the
    // input's sensitivity still decides what a conversion error inside a mapping may show.
    let compile_bindings = vec![
        VmCompileBinding::writeonly(namespace, output_schema.clone()),
        VmCompileBinding::readonly("input", input_schema.clone())
            .with_sensitivity(input_sensitivity.clone()),
        VmCompileBinding::readonly("message", input_schema).with_sensitivity(input_sensitivity),
    ];
    let mut error_sites = compiled_message_error_sites(
        parsed,
        &vec![MessageErrorOperation::Values; parsed.inner.set.len()],
        None,
    )
    .change_context_lazy(|| MappedValuesError::ErrorSites {
        label,
        emitter: emitter.clone(),
    })?;
    for site in error_sites.values_mut() {
        if site.operation != MessageErrorOperation::Values {
            continue;
        }
        let Some(index) = site.operation_index.map(|index| index.arch_into()) else {
            continue;
        };
        let Some(column) = columns.get(index) else {
            continue;
        };
        let internal_target = format!("{namespace}.c{index}");
        let external_target = format!("{namespace}.{column}");
        site.fields = SortedSet::from_unsorted(
            site.fields
                .iter()
                .map(|field| {
                    if field.as_str() == internal_target {
                        FieldPath::new(external_target.clone())
                    } else {
                        field.clone()
                    }
                })
                .collect(),
        );
    }
    let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
        parsed,
        output_schema.clone(),
        VmSchemaSensitivity::default(),
        compile_bindings,
        runtime_udf_compile_options(
            udfs,
            VmCompileOptions {
                settings: vm_settings,
                output_mode: VmOutputMode::ExplicitOnly,
                allow_sensitive_output: false,
                ..VmCompileOptions::default()
            },
        ),
    )
    .change_context_lazy(|| MappedValuesError::Compile {
        label,
        emitter: emitter.clone(),
    })?;
    Ok(CompiledSqlValuesProgram {
        program: Arc::new(compiled),
        label,
        error_sites,
    })
}

/// What one emitter's `VALUES` mapping is compiled from.
pub(in crate::runtime) struct MappedValuesProjectionInit<'a> {
    pub(in crate::runtime) vm_settings: nervix_vm::VmSettings,
    pub(in crate::runtime) emitter: &'a EmitterName,
    pub(in crate::runtime) mapping: &'a MappedValuesPlan,
    pub(in crate::runtime) input_schema: StdArc<arrow_schema::Schema>,
    /// The sensitivity of the input's fields, which decides what a conversion error in a mapped
    /// value may show.
    pub(in crate::runtime) input_sensitivity: VmSchemaSensitivity,
    pub(in crate::runtime) udfs: Option<&'a UdfExecutor>,
}

/// One emitter's `VALUES` mapping, compiled once at start and evaluated once per batch.
///
/// The mapping is evaluated column by column: the VM writes one output column per mapped value,
/// and the projection hands those columns to the emitter under their target names together with the
/// rows it must write. No row of the mapped batch is ever materialized as a scalar here.
pub(in crate::runtime) struct MappedValuesProjection {
    program: CompiledSqlValuesProgram,
    /// The mapped columns a row emitter reads, named by their target columns in mapping order and
    /// nullable because a mapped expression may evaluate to a typed null.
    mapped_schema: StdArc<arrow_schema::Schema>,
    target_columns: Vec<String>,
    /// The mapped columns whose store holds only part of their type's values.
    store_values: StoreValueChecks,
}

impl MappedValuesProjection {
    pub(in crate::runtime) fn compile(
        init: MappedValuesProjectionInit<'_>,
    ) -> error_stack::Result<Self, MappedValuesError> {
        let MappedValuesProjectionInit {
            vm_settings,
            emitter,
            mapping,
            input_schema,
            input_sensitivity,
            udfs,
        } = init;
        let program = compile_sql_values_program(
            emitter,
            mapping,
            input_schema,
            input_sensitivity,
            udfs,
            vm_settings,
        )?;
        let target_columns = mapping.columns.clone();
        let output_fields = program.program.output_schema.fields();
        if output_fields.len() != target_columns.len() {
            return Err(Report::new(MappedValuesError::ColumnCount {
                label: mapping.label,
                emitter: emitter.clone(),
                produced: output_fields.len(),
                mapped: target_columns.len(),
            }));
        }
        let fields = output_fields
            .iter()
            .zip(&target_columns)
            .map(|(field, column)| {
                arrow_schema::Field::new(column, field.data_type().clone(), true)
            })
            .collect::<Vec<_>>();
        let mapped_schema = StdArc::new(arrow_schema::Schema::new(fields));
        let store_values = StoreValueChecks::decide(
            mapping.label,
            mapping.namespace(),
            mapping.encodings,
            &mapped_schema,
        );
        Ok(Self {
            program,
            mapped_schema,
            target_columns,
            store_values,
        })
    }

    /// The mapped columns this projection produces, for an emitter that validates their exact types
    /// before its first batch arrives.
    pub(in crate::runtime) fn mapped_schema(&self) -> &StdArc<arrow_schema::Schema> {
        &self.mapped_schema
    }

    /// The target column each mapped column is written to, in mapping order.
    pub(in crate::runtime) fn target_columns(&self) -> &[String] {
        &self.target_columns
    }

    /// The mapped columns named by their target columns in mapping order, each nullable exactly
    /// when its expression can produce a null for a row the mapping does not reject. A row whose
    /// mapping fails holds a null in place of the value it could not produce, which is why the
    /// mapped batch's own schema keeps every column nullable; an emitter that requires a value in a
    /// column checks the mapping against these columns before its first batch arrives.
    pub(in crate::runtime) fn value_schema(&self) -> StdArc<arrow_schema::Schema> {
        let output_fields = self.program.program.output_schema.fields();
        let mut fields = Vec::with_capacity(self.target_columns.len());
        for (field, column) in output_fields.iter().zip(&self.target_columns) {
            fields.push(arrow_schema::Field::new(
                column,
                field.data_type().clone(),
                field.is_nullable(),
            ));
        }
        StdArc::new(arrow_schema::Schema::new(fields))
    }

    /// Evaluates the mapping once for `batch` and selects the rows the emitter still has to write.
    ///
    /// A row whose mapping failed carries a side error instead of a value, so it is rejected here
    /// with the structured message error its expression produced and never reaches the emitter.
    pub(in crate::runtime) async fn project(
        &self,
        executor: &Executor,
        ack_timing: &SharedRemoteAckTiming,
        batch_index: usize,
        batch: &RelayRecordBatch,
        execution_now: Timestamp,
        pending_rows: &[usize],
    ) -> EmitterRuntimeResult<ProjectedValueRows> {
        let output = self
            .execute(executor, ack_timing, batch, execution_now)
            .await?;
        let mut evaluated_rows = Vec::with_capacity(pending_rows.len());
        let mut rejected = Vec::new();
        for row in pending_rows {
            let Some(side_error) = output.errors().row(*row).first() else {
                evaluated_rows.push(*row);
                continue;
            };
            let reason = format!(
                "{} VALUES side error {}: {} at {}",
                self.program.label,
                side_error.code().as_str(),
                side_error.reason,
                side_error.span
            );
            rejected.push(RejectedEmitterRecord::structured(
                EmitterRecordPosition {
                    batch_index,
                    row_index: *row,
                },
                self.program
                    .structured_side_error(execution_now, reason, side_error.span),
            ));
        }
        let columns = output
            .columns()
            .iter()
            .map(VmTypedArray::to_array_ref)
            .collect::<Vec<_>>();
        let mapped =
            RecordBatch::try_new(self.mapped_schema.clone(), columns).map_err(|error| {
                Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                    "{} VALUES produced columns its mapped schema rejects: {error}",
                    self.program.label
                ))
            })?;
        // A row whose value its store does not hold never reaches the emitter: it is refused here,
        // naming the field, before any write could change or drop the value.
        let selected_rows = match self.store_values.is_empty() {
            true => evaluated_rows,
            false => {
                let mut selected_rows = Vec::with_capacity(evaluated_rows.len());
                for row in evaluated_rows {
                    let Some(refusal) = self.store_values.refusal(&mapped, row, execution_now)
                    else {
                        selected_rows.push(row);
                        continue;
                    };
                    rejected.push(RejectedEmitterRecord::structured(
                        EmitterRecordPosition {
                            batch_index,
                            row_index: row,
                        },
                        refusal,
                    ));
                }
                selected_rows
            }
        };
        Ok(ProjectedValueRows {
            batch_index,
            batch: mapped,
            selected_rows,
            rejected,
            execution_now,
        })
    }

    /// Runs the compiled mapping over one batch, producing one output column per mapped value.
    async fn execute(
        &self,
        executor: &Executor,
        ack_timing: &SharedRemoteAckTiming,
        batch: &RelayRecordBatch,
        execution_now: Timestamp,
    ) -> EmitterRuntimeResult<VmTypedBatch> {
        let side_inputs = HashMap::default();
        let lookup_columns = HashMap::default();
        let input = project_vm_input_batch(
            &self.program.program.input_schema,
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
        .map_err(|error| {
            error
                .change_context(EmitterRuntimeError::EncodeBatch)
                .attach_printable(format!(
                    "{} VALUES input projection failed",
                    self.program.label
                ))
        })?;
        let result = ack_timing
            .keep_alive_while_pending(
                batch,
                execute_program_with_selection_in_context(
                    executor,
                    &self.program.program,
                    &input,
                    &VmExecutionContext {
                        now: execution_now,
                        injector: None,
                    },
                ),
            )
            .await
            .map_err(|error| {
                error
                    .change_context(EmitterRuntimeError::EncodeBatch)
                    .attach_printable(format!("{} VALUES execution failed", self.program.label))
            })?;
        let row_count = batch.batch.batch().num_rows();
        if result.batch.row_count() != row_count {
            return Err(
                Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                    "{} VALUES produced {} rows for {} input records",
                    self.program.label,
                    result.batch.row_count(),
                    row_count
                )),
            );
        }
        Ok(result.batch)
    }
}

/// One batch of mapped columns, with the rows a row emitter writes and the rows it never sees.
pub(in crate::runtime) struct ProjectedValueRows {
    batch_index: usize,
    batch: RecordBatch,
    selected_rows: Vec<usize>,
    /// The rows whose mapping failed, which the host reports instead of writing them.
    rejected: Vec<RejectedEmitterRecord>,
    execution_now: Timestamp,
}

impl ProjectedValueRows {
    pub(in crate::runtime) fn take_rejected(&mut self) -> Vec<RejectedEmitterRecord> {
        std::mem::take(&mut self.rejected)
    }

    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.selected_rows.is_empty()
    }

    /// The rows this write carries, which the host reads to hand their acknowledgements over to a
    /// emitter that resolves them on its own commit boundary.
    pub(in crate::runtime) fn selected_rows(&self) -> &[usize] {
        &self.selected_rows
    }

    /// This batch as one carrier of a mapped-row write.
    pub(in crate::runtime) fn emitter_carrier(
        &self,
        acknowledgements: Option<EmitterRecordAcknowledgements>,
    ) -> MappedEmitterCarrier<'_> {
        MappedEmitterCarrier {
            batch_index: self.batch_index,
            batch: &self.batch,
            selected_rows: &self.selected_rows,
            occurred_at: self.execution_now,
            acknowledgements,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use futures_util::FutureExt as _;
    use nervix_connector::EmitterRowRequest;
    use nervix_connector_fake::{
        CarrierSelection as RecordedCarrier, EmitterObservations, FakeEmitter, HandedRequest,
        MemberAnswer, PublishAnswer as RequestAnswer, PublishScript, RequestPreparation,
        RowRequests, Rows,
    };
    use nervix_models::EmitterValueMapping;
    use nervix_primitives::sync::blocking::Mutex;

    use super::*;
    use crate::{
        runtime::test_fixtures::{
            emitter_context, expression, input_schema, named,
            node_worker_stack::on_a_node_worker_stack, test_schema,
        },
        runtime_schema::test_runtime_row,
    };

    fn recorded(batch_index: usize, rows: &[usize]) -> RecordedCarrier {
        RecordedCarrier {
            batch_index,
            rows: rows.to_vec(),
        }
    }

    fn source_batch(relay: &str, rows: i64, branch: Option<&str>) -> EmitterPublishBatch {
        let mut batch = test_batch(rows);
        batch.key = branch.map(|tenant| {
            BranchKey::from_fields([(
                named::<FieldName>("tenant"),
                RuntimeValue::String(tenant.to_string()),
            )])
            .expect("one string field makes a branch key")
        });
        EmitterPublishBatch::from_input(named(relay), batch, Timestamp::from_unix_nanos(7))
    }

    /// Successive carriers of one relay and branch travel in one write, and a carrier of another
    /// relay or branch starts the next one, so a write never mixes sources.
    #[nervix_primitives::test]
    async fn a_write_carries_successive_carriers_of_one_relay_and_branch() {
        let publisher = FakeEmitter::<Rows>::new(PublishScript::Repeat(RequestAnswer::ConfirmAll));
        let writes = publisher.observations();
        let mut connector = MappedRowEmitter::new(Box::new(publisher), test_projection());
        let mut batches = vec![
            source_batch("orders", 2, None),
            source_batch("orders", 1, None),
            source_batch("refunds", 1, None),
            source_batch("refunds", 2, Some("acme")),
            source_batch("refunds", 1, Some("acme")),
            source_batch("refunds", 1, Some("beta")),
            source_batch("orders", 1, None),
        ];

        connector
            .publish_batches(
                &emitter_context(),
                EmitterPublication {
                    batches: &mut batches,
                    payloads: &mut PreparedPayloads::default(),
                    client_payloads: &mut PreparedPayloads::default(),
                    requests: &mut PreparedPayloads::default(),
                    row_requests: &mut RowRequestStore::default(),
                },
            )
            .await
            .expect("every row is delivered");

        assert_eq!(
            writes.lock().selections(),
            vec![
                vec![recorded(0, &[0, 1]), recorded(1, &[0])],
                vec![recorded(2, &[0])],
                vec![recorded(3, &[0, 1]), recorded(4, &[0])],
                vec![recorded(5, &[0])],
                vec![recorded(6, &[0])],
            ]
        );
        assert!(
            batches
                .iter()
                .all(|batch| batch.resolved_rows().iter().all(|resolved| *resolved))
        );
    }

    fn mapping(column: &str, raw: &str) -> EmitterValueMapping {
        EmitterValueMapping {
            column: column.to_string(),
            expression: expression(raw),
        }
    }

    fn test_projection() -> MappedValuesProjection {
        let emitter: EmitterName = named("test_emitter");
        let schema = test_schema(&[("value", ParseAsType::I64), ("name", ParseAsType::String)]);
        let values = vec![
            mapping("id", "input.value"),
            mapping("label", "input.name"),
            mapping("doubled", "input.value * 2"),
        ];
        let mapping = MappedValuesPlan::decide(
            &emitter,
            &crate::emitter_start_plan::EmitterPlanLabel::new(
                nervix_models::ConnectorKind::ClickHouse,
            ),
            &values,
            None,
        )
        .expect("the mapping should lower");

        MappedValuesProjection::compile(MappedValuesProjectionInit {
            vm_settings: nervix_vm::VmSettings::default(),
            emitter: &emitter,
            mapping: &mapping,
            input_schema: schema.arrow_schema(),
            input_sensitivity: schema.vm_sensitivity(),
            udfs: None,
        })
        .expect("the test VALUES mapping should compile")
    }

    fn test_batch(rows: i64) -> RelayRecordBatch {
        let schema = test_schema(&[("value", ParseAsType::I64), ("name", ParseAsType::String)]);
        let messages = (0..rows)
            .map(|row| RelayMessage {
                key: None,
                record: test_runtime_row([
                    ("value".to_string(), RuntimeValue::I64(row)),
                    (
                        "name".to_string(),
                        RuntimeValue::String(format!("row-{row}")),
                    ),
                ]),
                acks: AckSet::empty(),
            })
            .collect();
        RelayRecordBatch::from_messages(schema, messages).expect("the test batch should build")
    }

    #[nervix_primitives::test]
    async fn mapped_columns_carry_every_selected_row_under_its_target_name() {
        let projection = test_projection();
        let batch = test_batch(3);

        let projected = projection
            .project(
                &Executor::default(),
                &SharedRemoteAckTiming::default(),
                4,
                &batch,
                Timestamp::from_unix_nanos(7),
                &[0, 2],
            )
            .await
            .expect("the mapping should project");

        let rows = projected.emitter_carrier(None);
        assert_eq!(rows.batch_index, 4);
        assert_eq!(projection.target_columns(), ["id", "label", "doubled"]);
        assert_eq!(rows.selected_rows, [0, 2]);
        assert_eq!(rows.occurred_at, Timestamp::from_unix_nanos(7));
        assert_eq!(rows.batch.num_columns(), 3);
        assert_eq!(rows.batch.num_rows(), 3);
        let doubled = rows
            .batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .expect("the mapped column keeps its exact type");
        assert_eq!(doubled.values().as_ref(), [0, 2, 4]);
    }

    #[nervix_primitives::test]
    async fn accepted_work_emitter_values_mapping_keeps_every_selected_row() {
        let executor = single_worker_executor();
        let projection = test_projection();
        let batch = test_batch(1025);
        let projected = accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuSemaphore::DataPath,
            projection.project(
                &executor,
                &SharedRemoteAckTiming::default(),
                4,
                &batch,
                Timestamp::from_unix_nanos(7),
                &[0, 1024],
            ),
        )
        .await
        .assured("a full data class cannot fail the accepted emitter mapping");
        let rows = projected.emitter_carrier(None);
        assert_eq!(rows.selected_rows, [0, 1024]);
        assert_eq!(rows.batch.num_rows(), 1025);
        let doubled = rows
            .batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .assured("the mapped column keeps its exact type");
        assert_eq!(doubled.value(1024), 2048);
    }

    /// A column keeps the nullability its expression infers, while the mapped batch makes every
    /// column nullable for the rows whose mapping fails.
    #[test]
    fn value_columns_are_nullable_exactly_where_their_expression_can_produce_a_null() {
        let emitter: EmitterName = named("test_emitter");
        let schema = test_schema(&[("value", ParseAsType::I64), ("name", ParseAsType::String)]);
        let values = vec![
            mapping("label", "input.name"),
            mapping("nonzero", "nullif(input.value, 0)"),
            mapping("doubled", "input.value * 2"),
        ];
        let mapping = MappedValuesPlan::decide(
            &emitter,
            &crate::emitter_start_plan::EmitterPlanLabel::new(
                nervix_models::ConnectorKind::Iceberg,
            ),
            &values,
            None,
        )
        .expect("the mapping should lower");
        let projection = MappedValuesProjection::compile(MappedValuesProjectionInit {
            vm_settings: nervix_vm::VmSettings::default(),
            emitter: &emitter,
            mapping: &mapping,
            input_schema: schema.arrow_schema(),
            input_sensitivity: schema.vm_sensitivity(),
            udfs: None,
        })
        .expect("the test VALUES mapping should compile");

        let value_schema = projection.value_schema();

        assert_eq!(
            value_schema.as_ref(),
            &arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("label", arrow_schema::DataType::Utf8, false),
                arrow_schema::Field::new("nonzero", arrow_schema::DataType::Int64, true),
                arrow_schema::Field::new("doubled", arrow_schema::DataType::Int64, false),
            ])
        );
        for field in projection.mapped_schema().fields() {
            assert!(
                field.is_nullable(),
                "{} is nullable in the mapped batch",
                field.name()
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_mapping_that_fails_rejects_its_row_instead_of_selecting_it() {
        let emitter: EmitterName = named("test_emitter");
        let schema = test_schema(&[("value", ParseAsType::I64), ("name", ParseAsType::String)]);
        let values = vec![mapping("ratio", "100 / input.value")];
        let mapping = MappedValuesPlan::decide(
            &emitter,
            &crate::emitter_start_plan::EmitterPlanLabel::new(
                nervix_models::ConnectorKind::ClickHouse,
            ),
            &values,
            None,
        )
        .expect("the mapping should lower");
        let projection = MappedValuesProjection::compile(MappedValuesProjectionInit {
            vm_settings: nervix_vm::VmSettings::default(),
            emitter: &emitter,
            mapping: &mapping,
            input_schema: schema.arrow_schema(),
            input_sensitivity: schema.vm_sensitivity(),
            udfs: None,
        })
        .expect("the test VALUES mapping should compile");
        let batch = test_batch(3);

        let mut projected = projection
            .project(
                &Executor::default(),
                &SharedRemoteAckTiming::default(),
                0,
                &batch,
                Timestamp::from_unix_nanos(7),
                &[0, 1, 2],
            )
            .await
            .expect("the mapping should project");

        let rejected = projected.take_rejected();
        assert_eq!(projected.emitter_carrier(None).selected_rows, [1, 2]);
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].position.row_index, 0);
        let error = rejected[0]
            .structured_error()
            .expect("a failed mapping carries its structured message error");
        assert_eq!(error.operation, MessageErrorOperation::Values);
        assert!(
            error.message.contains("CLICKHOUSE VALUES side error"),
            "unexpected side error message: {}",
            error.message
        );
    }

    #[nervix_primitives::test]
    async fn projection_failure_keeps_the_schema_report_under_emitter_context() {
        let projection = test_projection();
        let schema = test_schema(&[("other", ParseAsType::I64)]);
        let batch = RelayRecordBatch::from_messages(
            schema,
            vec![RelayMessage {
                key: None,
                record: test_runtime_row([("other".to_string(), RuntimeValue::I64(1))]),
                acks: AckSet::empty(),
            }],
        )
        .expect("the unrelated relay batch still has a valid schema");
        let report = projection
            .execute(
                &Executor::default(),
                &SharedRemoteAckTiming::default(),
                &batch,
                Timestamp::from_unix_nanos(7),
            )
            .await
            .expect_err("the VALUES program requires fields the relay batch lacks");
        assert!(matches!(
            report.current_context(),
            EmitterRuntimeError::EncodeBatch
        ));
        assert!(report.contains::<RuntimeSchemaError>());
        assert!(format!("{report:?}").contains("CLICKHOUSE VALUES input projection failed"));
    }

    /// The projection evaluates one program and builds one Arrow batch, so its allocation count is
    /// a property of the batch and not of the rows inside it.
    #[nervix_primitives::test]
    async fn projecting_allocates_per_batch_and_not_per_row() {
        let projection = test_projection();
        let narrow = test_batch(8);
        let wide = test_batch(512);
        let narrow_rows = (0..8).collect::<Vec<_>>();
        let wide_rows = (0..512).collect::<Vec<_>>();
        let execution_now = Timestamp::from_unix_nanos(7);
        // The first projection resolves the lazily built parts of the program, so both counted
        // projections measure steady-state work.
        projection
            .project(
                &Executor::default(),
                &SharedRemoteAckTiming::default(),
                0,
                &narrow,
                execution_now,
                &narrow_rows,
            )
            .await
            .expect("the warm-up projection should succeed");

        // Each projection is polled exactly once, so no other task runs on this thread while the
        // counter is reading. Yielding first gives that poll a fresh scheduling budget.
        nervix_primitives::task::yield_now().await;
        let (narrow_allocations, narrow_projected) = alloc_count::alloc_count!({
            projection
                .project(
                    &Executor::default(),
                    &SharedRemoteAckTiming::default(),
                    0,
                    &narrow,
                    execution_now,
                    &narrow_rows,
                )
                .now_or_never()
        });
        nervix_primitives::task::yield_now().await;
        let (wide_allocations, wide_projected) = alloc_count::alloc_count!({
            projection
                .project(
                    &Executor::default(),
                    &SharedRemoteAckTiming::default(),
                    0,
                    &wide,
                    execution_now,
                    &wide_rows,
                )
                .now_or_never()
        });

        assert_eq!(
            narrow_projected
                .expect("projecting a batch never waits")
                .expect("the narrow projection should succeed")
                .emitter_carrier(None)
                .selected_rows
                .len(),
            8
        );
        assert_eq!(
            wide_projected
                .expect("projecting a batch never waits")
                .expect("the wide projection should succeed")
                .emitter_carrier(None)
                .selected_rows
                .len(),
            512
        );
        assert_eq!(
            (
                narrow_allocations.alloc_calls,
                narrow_allocations.realloc_calls
            ),
            (wide_allocations.alloc_calls, wide_allocations.realloc_calls),
            "projecting 64 times as many rows must cost the same allocations"
        );
    }

    /// One buffered batch whose rows each carry an acknowledgement root of their own, and the
    /// completions of those roots in row order.
    fn acknowledged_batch(values: &[i64]) -> (EmitterPublishBatch, Vec<AckCompletion>) {
        let mut messages = Vec::with_capacity(values.len());
        let mut completions = Vec::with_capacity(values.len());
        for value in values {
            let (acks, completion) = AckSet::root();
            messages.push(RelayMessage {
                key: None,
                record: test_runtime_row([("value".to_string(), RuntimeValue::I64(*value))]),
                acks,
            });
            completions.push(completion);
        }
        let batch = RelayRecordBatch::from_messages(input_schema(), messages)
            .expect("the test rows match the emitter input schema");
        (
            EmitterPublishBatch::from_batch(batch, Timestamp::from_unix_nanos(10)),
            completions,
        )
    }

    /// The projection an OTEL-like emitter maps its one input value through.
    fn value_projection() -> MappedValuesProjection {
        let emitter: EmitterName = named("test_emitter");
        let values = [mapping("value", "input.value")];
        let mapping = MappedValuesPlan::decide(
            &emitter,
            &crate::emitter_start_plan::EmitterPlanLabel::new(nervix_models::ConnectorKind::Otel),
            &values,
            None,
        )
        .expect("the mapping should lower");
        MappedValuesProjection::compile(MappedValuesProjectionInit {
            vm_settings: nervix_vm::VmSettings::default(),
            emitter: &emitter,
            mapping: &mapping,
            input_schema: input_schema().arrow_schema(),
            input_sensitivity: input_schema().vm_sensitivity(),
            udfs: None,
        })
        .expect("the test VALUES mapping should compile")
    }

    /// A scripted row request emitter paired with its projection, and what the test reads back from
    /// it: how many preparations it made, and every write it was handed.
    struct ScriptedRequests {
        connector: MappedRequestEmitter,
        observations: Arc<Mutex<EmitterObservations<Vec<EmitterRowRequest>>>>,
    }

    fn scripted_requests(answers: impl IntoIterator<Item = RequestAnswer>) -> ScriptedRequests {
        let publisher =
            FakeEmitter::<RowRequests>::new(PublishScript::Finite(answers.into_iter().collect()));
        let observations = publisher.observations();
        ScriptedRequests {
            connector: MappedRequestEmitter::new(Box::new(publisher), value_projection()),
            observations,
        }
    }

    #[nervix_primitives::test]
    async fn a_request_whose_outcome_is_unknown_is_sent_again_unchanged_without_preparing_it_again()
    {
        let context = emitter_context();
        let ScriptedRequests {
            mut connector,
            observations,
        } = scripted_requests([
            RequestAnswer::DeliverFirstThenFail,
            RequestAnswer::ConfirmAll,
        ]);
        let (first, first_completions) = acknowledged_batch(&[1, 2, 3]);
        let mut batches = vec![first];
        let mut row_requests = RowRequestStore::default();

        let failed = connector
            .publish_batches(
                &context,
                EmitterPublication {
                    batches: &mut batches,
                    payloads: &mut PreparedPayloads::default(),
                    client_payloads: &mut PreparedPayloads::default(),
                    requests: &mut PreparedPayloads::default(),
                    row_requests: &mut row_requests,
                },
            )
            .await
            .expect_err("the emitter failed before answering for its second request");
        assert!(emitter_publish_error_is_retryable(&failed));
        assert_eq!(batches[0].resolved_rows(), vec![true, true, false]);
        assert!(
            batches[0].pending_record_rows().is_empty(),
            "the unanswered request still carries its row, so no attempt prepares it again"
        );

        // A batch buffered after the failed attempt is prepared on its own, after the request the
        // emitter kept.
        let (second, second_completions) = acknowledged_batch(&[4]);
        batches.push(second);
        connector
            .publish_batches(
                &context,
                EmitterPublication {
                    batches: &mut batches,
                    payloads: &mut PreparedPayloads::default(),
                    client_payloads: &mut PreparedPayloads::default(),
                    requests: &mut PreparedPayloads::default(),
                    row_requests: &mut row_requests,
                },
            )
            .await
            .expect("the retry is delivered");

        assert_eq!(
            observations.lock().requests(),
            vec![
                vec![
                    HandedRequest::new(0, "preparation 0 of [0, 1]"),
                    HandedRequest::new(1, "preparation 0 of [2]"),
                ],
                vec![
                    HandedRequest::new(0, "preparation 0 of [2]"),
                    HandedRequest::new(1, "preparation 1 of [0]"),
                ],
            ],
            "the retry sends the kept request byte for byte, ahead of the one prepared after it"
        );
        assert_eq!(
            observations.lock().preparations,
            2,
            "each batch is prepared once"
        );
        assert!(row_requests.is_empty());
        for completion in first_completions.into_iter().chain(second_completions) {
            assert_eq!(completion.wait().await, AckOutcome::Ack);
        }
    }

    /// A request the emitter divides ends its write. Its parts take its place and are sent at once,
    /// in the next write, ahead of the request after them, and each part's answer settles only the
    /// row it carries. Nothing is prepared again.
    #[test]
    fn a_divided_request_is_sent_again_as_its_parts_at_once_ahead_of_the_requests_after_it() {
        on_a_node_worker_stack(sends_the_parts_of_a_divided_request());
    }

    async fn sends_the_parts_of_a_divided_request() {
        let context = emitter_context();
        let ScriptedRequests {
            mut connector,
            observations,
        } = scripted_requests([
            RequestAnswer::DivideAt(1),
            RequestAnswer::Members(vec![
                MemberAnswer::Reject("refused".to_string()),
                MemberAnswer::Deliver,
                MemberAnswer::Deliver,
            ]),
        ]);
        let (batch, completions) = acknowledged_batch(&[1, 2, 3, 4, 5]);
        let mut batches = vec![batch];
        let mut row_requests = RowRequestStore::default();

        connector
            .publish_batches(
                &context,
                EmitterPublication {
                    batches: &mut batches,
                    payloads: &mut PreparedPayloads::default(),
                    client_payloads: &mut PreparedPayloads::default(),
                    requests: &mut PreparedPayloads::default(),
                    row_requests: &mut row_requests,
                },
            )
            .await
            .expect("the parts are answered in the write after the division");

        assert_eq!(
            observations.lock().requests(),
            vec![
                vec![
                    HandedRequest::new(0, "preparation 0 of [0, 1]"),
                    HandedRequest::new(1, "preparation 0 of [2, 3]"),
                    HandedRequest::new(2, "preparation 0 of [4]"),
                ],
                vec![
                    HandedRequest::new(0, "preparation 0 of [2, 3] part 0"),
                    HandedRequest::new(1, "preparation 0 of [2, 3] part 1"),
                    HandedRequest::new(2, "preparation 0 of [4]"),
                ],
            ],
            "the parts are sent at once, before the request that followed the divided one"
        );
        let mut members = Vec::new();
        for request in &observations.lock().writes[1] {
            members.push(request.members.get());
        }
        assert_eq!(members, vec![1, 1, 1]);
        assert_eq!(
            observations.lock().preparations,
            1,
            "nothing is prepared again"
        );
        assert!(row_requests.is_empty());
        assert_eq!(batches[0].resolved_rows(), vec![true; 5]);
        let [first, second, third, fourth, fifth] =
            completions.try_into().expect("the batch has five rows");
        assert_eq!(first.wait().await, AckOutcome::Ack);
        assert_eq!(second.wait().await, AckOutcome::Ack);
        assert_eq!(
            third.wait().await,
            AckOutcome::NoAck("refused".to_string()),
            "only the row its part's own answer refused is rejected"
        );
        assert_eq!(fourth.wait().await, AckOutcome::Ack);
        assert_eq!(fifth.wait().await, AckOutcome::Ack);
    }

    #[nervix_primitives::test]
    async fn a_division_into_one_part_keeps_every_request_and_is_not_retried() {
        let context = emitter_context();
        let ScriptedRequests {
            mut connector,
            observations: _,
        } = scripted_requests([RequestAnswer::DivideAt(2)]);
        let (batch, _completions) = acknowledged_batch(&[1, 2, 3, 4, 5]);
        let mut batches = vec![batch];
        let mut row_requests = RowRequestStore::default();

        let error = connector
            .publish_batches(
                &context,
                EmitterPublication {
                    batches: &mut batches,
                    payloads: &mut PreparedPayloads::default(),
                    client_payloads: &mut PreparedPayloads::default(),
                    requests: &mut PreparedPayloads::default(),
                    row_requests: &mut row_requests,
                },
            )
            .await
            .expect_err("a request of one row cannot be divided");

        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::RowRequestDivision {
                record: 2,
                violation: RowRequestDivisionViolation::TooFewParts { parts: 1 },
            }
        );
        assert!(!emitter_publish_error_is_retryable(&error));
        assert_eq!(batches[0].resolved_rows(), vec![false; 5]);
        assert_eq!(row_requests.next_write().records.len(), 3);
    }

    #[nervix_primitives::test]
    async fn a_preparation_that_breaks_its_contract_keeps_nothing_and_is_not_retried() {
        let context = emitter_context();
        let mut publisher = FakeEmitter::<RowRequests>::new([]);
        publisher.preparation = RequestPreparation::ForeignRow;
        let mut connector = MappedRequestEmitter::new(Box::new(publisher), value_projection());
        let (batch, _completions) = acknowledged_batch(&[1, 2]);
        let mut batches = vec![batch];
        let mut row_requests = RowRequestStore::default();

        let error = connector
            .publish_batches(
                &context,
                EmitterPublication {
                    batches: &mut batches,
                    payloads: &mut PreparedPayloads::default(),
                    client_payloads: &mut PreparedPayloads::default(),
                    requests: &mut PreparedPayloads::default(),
                    row_requests: &mut row_requests,
                },
            )
            .await
            .expect_err("the preparation names a row the write did not hand over");

        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::RowPreparation {
                batch_index: 0,
                violation: RowPreparationViolation::Unselected { batch: 0, row: 2 },
            }
        );
        assert!(!emitter_publish_error_is_retryable(&error));
        assert!(row_requests.is_empty());
        assert_eq!(batches[0].pending_record_rows(), vec![0, 1]);
    }

    #[test]
    fn mapped_value_decision_requires_mappings() {
        let emitter = EmitterName::parse("output").expect("valid emitter name");
        let errors = [
            nervix_models::ConnectorKind::Iceberg,
            nervix_models::ConnectorKind::ClickHouse,
        ]
        .map(|kind| {
            let label = crate::emitter_start_plan::EmitterPlanLabel::new(kind);
            MappedValuesPlan::decide(&emitter, &label, &[], None).err()
        });
        for result in errors {
            let Some(error) = result else {
                panic!("empty VALUES mappings must fail before compilation")
            };
            assert!(
                error
                    .to_string()
                    .contains("requires at least one VALUES mapping")
            );
        }
    }

    #[test]
    fn sql_value_type_failure_keeps_emitter_and_vm_compile_context() {
        let emitter: EmitterName = named("test_emitter");
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        let values = [mapping("external_id", "input.missing")];
        let mapping = MappedValuesPlan::decide(
            &emitter,
            &crate::emitter_start_plan::EmitterPlanLabel::new(
                nervix_models::ConnectorKind::ClickHouse,
            ),
            &values,
            None,
        )
        .assured("the syntactically valid fixture mapping lowers before type checking");
        let report = MappedValuesProjection::compile(MappedValuesProjectionInit {
            vm_settings: nervix_vm::VmSettings::default(),
            emitter: &emitter,
            mapping: &mapping,
            input_schema: schema.arrow_schema(),
            input_sensitivity: schema.vm_sensitivity(),
            udfs: None,
        })
        .err()
        .assured("the mapping refers to a field absent from the declared input schema");
        assert!(matches!(
            report.current_context(),
            MappedValuesError::TypeInference {
                label: "CLICKHOUSE",
                emitter: failed,
            } if failed == &emitter
        ));
        assert!(report.contains::<nervix_vm::CompileError>());
        assert!(format!("{report:#}").contains("missing"), "{report:#}");
    }
}
