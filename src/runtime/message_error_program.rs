//! Running one program of an error arm for a failed row or an output without an input row.
//!
//! Layer: data plane.
//! - **Owns.** The scopes an error arm reads of one failure, gathered once for every program
//!   that reads them, and running a condition or a record construction over them.
//! - **Depends on.** Compiled error arm programs, Arrow batches and the VM.
//! - **Must not know.** Scheduled Models, which arm handles an error or where its record goes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;

use super::*;

/// Why one program of an error arm produced nothing.
#[derive(Debug, thiserror::Error)]
pub(super) enum MessageErrorProgramError {
    #[error("failed to compute error arm lookup columns")]
    LookupColumns,
    #[error("failed to project the error arm VM input")]
    InputProjection,
    #[error("error arm program execution failed")]
    Execution,
    #[error("error arm SET produced {rows} rows for one error")]
    RowCount { rows: usize },
    #[error("error arm program recorded {} at {span}", .code.as_str())]
    SideError {
        code: nervix_vm::ErrorCode,
        span: VmSpan,
    },
    #[error("failed to project the error arm output")]
    OutputProjection,
    #[error("failed to materialize the error arm output row")]
    OutputRow,
}

/// What the failed operation left of the row, beside the row itself.
#[derive(Clone, Copy)]
pub(super) struct MessageErrorRemains<'a> {
    pub(super) partial_output: Option<&'a RuntimeRecordBatch>,
    pub(super) materialized_state: &'a HashMap<String, RuntimeValue>,
    pub(super) ingest_metadata: Option<&'a IngestFilterMapMetadata>,
    /// The bytes of a payload that failed before it became rows, which an arm reads as
    /// `error.payload`.
    pub(super) payload: Option<&'a bytes::Bytes>,
}

/// Delivery context for one error. A failed output can carry its branch and time without a row.
#[derive(Clone, Copy)]
pub(super) struct MessageErrorProgramInput<'a> {
    pub(super) record: Option<&'a RuntimeRow>,
    pub(super) key: &'a Option<BranchKey>,
    pub(super) metadata: &'a RuntimeRecordMetadata,
    pub(super) acks: &'a AckSet,
}

impl<'a> From<&'a RelayMessage> for MessageErrorProgramInput<'a> {
    fn from(message: &'a RelayMessage) -> Self {
        Self {
            record: Some(&message.record),
            key: &message.key,
            metadata: message.record.metadata(),
            acks: &message.acks,
        }
    }
}

/// Every scope an error arm reads of one failure. An arm's condition and each record it sends
/// read the same scopes, so they are gathered once for the error.
pub(super) struct MessageErrorProgramScope<'a> {
    input: MessageErrorProgramInput<'a>,
    carrier: RuntimeRecordBatch,
    namespace_batches: Vec<(&'a str, &'a RuntimeRecordBatch)>,
    side_inputs: HashMap<String, RuntimeValue>,
    ingest_metadata: Option<&'a IngestFilterMapMetadata>,
    /// The field of the `error` scope no scalar holds, the payload's bytes or null, as one
    /// record.
    error_record: RuntimeRecordBatch,
}

impl<'a> MessageErrorProgramScope<'a> {
    pub(super) fn new(
        input: MessageErrorProgramInput<'a>,
        error: &StructuredMessageError,
        remains: MessageErrorRemains<'a>,
    ) -> Self {
        let MessageErrorRemains {
            partial_output,
            materialized_state,
            ingest_metadata,
            payload,
        } = remains;
        let namespace_batches = match partial_output {
            Some(batch) => vec![("partial_output", batch)],
            None => Vec::new(),
        };
        let mut side_inputs = materialized_state.clone();
        let error_field = |field: &str| format!("error.{field}");
        side_inputs.insert(
            error_field(message_error_scope::REFERENCE),
            RuntimeValue::String(error.reference.to_string()),
        );
        side_inputs.insert(
            error_field(message_error_scope::CLASS),
            RuntimeValue::String(error.class.as_str().to_string()),
        );
        side_inputs.insert(
            error_field(message_error_scope::MESSAGE),
            RuntimeValue::String(error.message.clone()),
        );
        side_inputs.insert(
            error_field(message_error_scope::OPERATION),
            RuntimeValue::String(error.operation.as_ref().to_string()),
        );
        if let Some(operation_index) = error.operation_index {
            side_inputs.insert(
                error_field(message_error_scope::OPERATION_INDEX),
                RuntimeValue::U32(operation_index),
            );
        }
        side_inputs.insert(
            error_field(message_error_scope::FIELDS),
            RuntimeValue::Vec(
                error
                    .fields
                    .iter()
                    .map(|field| RuntimeValue::String(field.as_str().to_string()))
                    .collect(),
            ),
        );
        side_inputs.insert(
            error_field(message_error_scope::OCCURRED_AT),
            RuntimeValue::Datetime(error.occurred_at.as_datetime().fixed_offset()),
        );
        side_inputs.insert(
            error_field(message_error_scope::NODE),
            RuntimeValue::String(error.node.identifier.as_str().to_string()),
        );
        side_inputs.insert(
            error_field(message_error_scope::NODE_KIND),
            RuntimeValue::String(error.node.kind.as_str().to_string()),
        );
        if let Some(external_code) = &error.external_code {
            side_inputs.insert(
                error_field(message_error_scope::EXTERNAL_CODE),
                RuntimeValue::String(external_code.as_str().to_string()),
            );
        }
        if let Some(retry_after) = error.retry_after {
            side_inputs.insert(
                error_field(message_error_scope::RETRY_AFTER),
                RuntimeValue::Duration(retry_after),
            );
        }
        Self {
            carrier: match input.record {
                Some(record) => record.one_row_batch(),
                None => error_without_input_carrier(),
            },
            input,
            namespace_batches,
            side_inputs,
            ingest_metadata,
            error_record: error_payload_record(payload),
        }
    }

    /// The namespaces whose fields a program reads from a record: what the failed operation left
    /// of its output, and the payload's bytes.
    fn namespaces(&self) -> Vec<(&str, &RuntimeRecordBatch)> {
        let mut namespaces = self.namespace_batches.clone();
        namespaces.push(("error", &self.error_record));
        namespaces
    }

    /// Whether `condition` holds for the row: true, rather than false or null.
    pub(super) async fn holds(
        &self,
        run: ProgramRun<'_>,
        condition: &CompiledProgramWithMaterializedInterest,
    ) -> error_stack::Result<bool, MessageErrorProgramError> {
        let result = self.execute(run, condition).await?;
        Ok(result.selected_rows.is_single(0))
    }

    /// The record `program` constructs from the row.
    pub(super) async fn record(
        &self,
        run: ProgramRun<'_>,
        program: &CompiledProgramWithMaterializedInterest,
    ) -> error_stack::Result<RuntimeRow, MessageErrorProgramError> {
        let result = self.execute(run, program).await?;
        if result.batch.row_count() != 1 {
            return Err(Report::new(MessageErrorProgramError::RowCount {
                rows: result.batch.row_count(),
            }));
        }
        let output = vm_typed_batch_selected_rows_to_runtime_batch(&result.batch, &[0])
            .change_context(MessageErrorProgramError::OutputProjection)?;
        RuntimeRow::new(Arc::new(output), 0, self.input.metadata.clone())
            .change_context(MessageErrorProgramError::OutputRow)
    }

    /// Runs `program` over the row, reporting the row's acknowledgements alive while it waits.
    async fn execute(
        &self,
        run: ProgramRun<'_>,
        program: &CompiledProgramWithMaterializedInterest,
    ) -> error_stack::Result<nervix_vm::ExecutionResult, MessageErrorProgramError> {
        let keys = std::slice::from_ref(self.input.key);
        let namespaces = self.namespaces();
        let lookup_columns = run
            .ack_timing
            .keep_alive_while_pending(
                self.input.acks,
                compute_lookup_hash_map_columns(
                    run.executor,
                    program,
                    &FilterMapBatchInputs {
                        carrier: &self.carrier,
                        namespace_batches: &namespaces,
                        keys,
                        side_inputs: &self.side_inputs,
                        ingest_metadata: self.ingest_metadata,
                    },
                    run.now,
                    None,
                ),
            )
            .await
            .change_context(MessageErrorProgramError::LookupColumns)?;
        let uninitialized = VmUninitializedInput {
            fields: program
                .compiled
                .input_schema
                .fields()
                .iter()
                .filter(|field| field.name().starts_with("error_output."))
                .map(|field| field.name().clone())
                .collect(),
        };
        let batch = project_vm_input_batch(
            &program.compiled.input_schema,
            &VmInputProjectionSources {
                carrier: &self.carrier,
                namespace_batches: &namespaces,
                strict_namespaces: &["partial_output"],
                keys,
                side_inputs: &self.side_inputs,
                ingest_metadata: self.ingest_metadata,
                lookup_columns: &lookup_columns,
                uninitialized: Some(&uninitialized),
            },
            None,
        )
        .change_context(MessageErrorProgramError::InputProjection)?;
        let result = run
            .ack_timing
            .keep_alive_while_pending(
                self.input.acks,
                execute_program_with_selection_in_context(
                    run.executor,
                    &program.compiled,
                    &batch,
                    &VmExecutionContext {
                        now: run.now,
                        injector: Some(IngestHeaderFunctionInjector::from_metadata(
                            self.ingest_metadata,
                            batch.row_count(),
                        )),
                    },
                ),
            )
            .await
            .change_context(MessageErrorProgramError::Execution)?;
        if result.batch.row_count() != 0
            && let Some(side_error) = result.batch.errors().row(0).first()
        {
            return Err(Report::new(MessageErrorProgramError::SideError {
                code: side_error.code(),
                span: side_error.span,
            }));
        }
        Ok(result)
    }
}

/// The one record of the `error` scope's `payload` field, which holds `payload`'s bytes, or null
/// for a failure no refused payload stands for.
fn error_payload_record(payload: Option<&bytes::Bytes>) -> RuntimeRecordBatch {
    let field = arrow_schema::Field::new(
        message_error_scope::PAYLOAD,
        arrow_schema::DataType::Binary,
        true,
    );
    let schema = StdArc::new(arrow_schema::Schema::new(vec![field]));
    let bytes = payload.map(|payload| payload.as_ref());
    let column: ArrayRef = StdArc::new(arrow_array::BinaryArray::from(vec![bytes]));
    let records = RecordBatch::try_new(schema.clone(), vec![column])
        .assured("one binary column of one row matches the one binary field declared above");
    RuntimeRecordBatch::from_record_batch(schema, records)
        .assured("a binary column is a type every runtime record holds")
}

/// A program evaluates one error even when it has no input fields.
fn error_without_input_carrier() -> RuntimeRecordBatch {
    let schema = StdArc::new(arrow_schema::Schema::empty());
    let records = RecordBatch::try_new_with_options(
        schema.clone(),
        Vec::new(),
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .verified("one row without columns has an empty Arrow schema and an explicit row count");
    RuntimeRecordBatch::from_record_batch(schema, records)
        .verified("the error carrier uses the same empty schema as its Arrow batch")
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use ahash::HashMap;
    use nervix_models::{
        ExternalErrorCode, FieldPath, MessageErrorOperation, ParseAsType, StructuredMessageError,
        Timestamp,
    };
    use sorted_vec::SortedSet;

    use super::*;
    use crate::{
        runtime::message_error::MessageErrorHandlingError,
        runtime_ack::AckSet,
        runtime_schema::{RuntimeValue, test_runtime_row},
    };

    fn lowered_set(source: &str) -> nervix_vm::program::SpannedNode<nervix_vm::program::Program> {
        lower_route_construction(
            &construction(source),
            SemanticScopePolicy::read_write("error_output", "error_output"),
        )
        .expect("the test error SET lowers")
    }

    #[nervix_primitives::test]
    async fn accepted_work_error_record_assignments_keep_captured_snapshots_while_waiting() {
        let source = test_runtime_row([("input_id".to_string(), RuntimeValue::U32(7))]);
        let message = RelayMessage {
            key: None,
            record: source,
            acks: AckSet::empty(),
        };
        let partial_output =
            test_runtime_row([("total".to_string(), RuntimeValue::I64(41))]).one_row_batch();
        let materialized_state = HashMap::from_iter([(
            "relay_state.profiles.plan".to_string(),
            RuntimeValue::String("pro".to_string()),
        )]);
        let reference = uuid::Uuid::now_v7();
        let occurred_at = Timestamp::now();
        let error = StructuredMessageError {
            reference,
            class: MessageErrorClass::REFUSED,
            message: "division failed".to_string(),
            operation: MessageErrorOperation::Set,
            operation_index: Some(2),
            fields: SortedSet::from_unsorted(vec![
                FieldPath::new("input.denominator"),
                FieldPath::new("output.total"),
            ]),
            occurred_at,
            node: NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("calculate")),
            external_code: ExternalErrorCode::new("23514"),
            retry_after: None,
        };
        let input_schema = test_schema(&[("input_id", ParseAsType::U32)]);
        let partial_schema = test_schema(&[("total", ParseAsType::I64)]);
        let state_schema = test_schema(&[("plan", ParseAsType::String)]);
        let output_schema = test_optional_schema(&[
            OptionalTestField {
                name: "input_id",
                ty: ParseAsType::U32,
                optional: false,
            },
            OptionalTestField {
                name: "message_digest",
                ty: ParseAsType::String,
                optional: false,
            },
            OptionalTestField {
                name: "attempted",
                ty: ParseAsType::I64,
                optional: true,
            },
            OptionalTestField {
                name: "plan",
                ty: ParseAsType::String,
                optional: false,
            },
            OptionalTestField {
                name: "operation",
                ty: ParseAsType::String,
                optional: false,
            },
            OptionalTestField {
                name: "operation_index",
                ty: ParseAsType::U32,
                optional: true,
            },
            OptionalTestField {
                name: "class",
                ty: ParseAsType::String,
                optional: false,
            },
            OptionalTestField {
                name: "node",
                ty: ParseAsType::String,
                optional: false,
            },
            OptionalTestField {
                name: "node_kind",
                ty: ParseAsType::String,
                optional: false,
            },
            OptionalTestField {
                name: "external_code",
                ty: ParseAsType::String,
                optional: true,
            },
        ]);
        let materialized_specs = HashMap::from_iter([(
            named("profiles"),
            RuntimeMaterializedRelaySpec::new(
                state_schema.arrow_schema(),
                VmSchemaSensitivity::default(),
                ResolvedParametrization::unparametrized(),
            ),
        )]);
        let lowered = lowered_set(
            "SET input_id = input.input_id, message_digest = md5(error.message), attempted = \
             partial_output.total, plan = relay_state.profiles.plan, operation = error.operation, \
             operation_index = error.operation_index, class = error.class, node = error.node, \
             node_kind = error.node_kind, external_code = error.external_code",
        );
        let program = compile_message_error_set_program(
            &named("calculate"),
            &lowered,
            output_schema,
            MessageErrorCompileSchemas {
                input: Some(input_schema),
                left: None,
                right: None,
                partial_output: Some(partial_schema),
                current_parametrization: ResolvedParametrization::unparametrized(),
                allow_header_reads: false,
                sides_optional: false,
                ingest_metadata: None,
            },
            RuntimeVmCompileContext {
                settings: offloaded_vm_settings(),
                available_materialized_streams: &materialized_specs,
                available_lookups: &HashMap::default(),
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        )
        .expect("the error arm SET should compile through the VM");
        let executor = single_worker_executor();
        let scope = MessageErrorProgramScope::new(
            (&message).into(),
            &error,
            MessageErrorRemains {
                partial_output: Some(&partial_output),
                materialized_state: &materialized_state,
                ingest_metadata: None,
                payload: None,
            },
        );
        let output = accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuSemaphore::DataPath,
            scope.record(
                ProgramRun {
                    executor: &executor,
                    now: occurred_at,
                    ack_timing: &SharedRemoteAckTiming::default(),
                },
                &program,
            ),
        )
        .await
        .expect("the error arm SET should execute through the VM");

        assert_eq!(row_value(&output, "input_id"), Some(RuntimeValue::U32(7)));
        assert_eq!(row_value(&output, "attempted"), Some(RuntimeValue::I64(41)));
        assert_eq!(
            row_value(&output, "plan"),
            Some(RuntimeValue::String("pro".to_string()))
        );
        assert_eq!(
            row_value(&output, "operation"),
            Some(RuntimeValue::String("set".to_string()))
        );
        assert_eq!(
            row_value(&output, "operation_index"),
            Some(RuntimeValue::U32(2))
        );
        assert_eq!(
            row_value(&output, "class"),
            Some(RuntimeValue::String("refused".to_string()))
        );
        assert_eq!(
            row_value(&output, "node"),
            Some(RuntimeValue::String("calculate".to_string()))
        );
        assert_eq!(
            row_value(&output, "node_kind"),
            Some(RuntimeValue::String("window_processor".to_string()))
        );
        assert_eq!(
            row_value(&output, "external_code"),
            Some(RuntimeValue::String("23514".to_string()))
        );
        let Some(RuntimeValue::String(digest)) = row_value(&output, "message_digest") else {
            panic!("message digest should be a string");
        };
        assert_eq!(digest.len(), 32);
    }

    #[nervix_primitives::test]
    async fn message_error_record_construction_failure_is_distinct_from_the_original_error() {
        let output_schema = test_optional_schema(&[OptionalTestField {
            name: "result",
            ty: ParseAsType::I64,
            optional: false,
        }]);
        let lowered = lowered_set("SET result = 1 / 0");
        let program = compile_message_error_set_program(
            &named("calculate"),
            &lowered,
            output_schema,
            MessageErrorCompileSchemas {
                input: None,
                left: None,
                right: None,
                partial_output: None,
                current_parametrization: ResolvedParametrization::unparametrized(),
                allow_header_reads: false,
                sides_optional: false,
                ingest_metadata: None,
            },
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &HashMap::default(),
                available_lookups: &HashMap::default(),
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        )
        .expect("the error arm SET should compile");
        let reference = uuid::Uuid::now_v7();
        let fields = SortedSet::from_unsorted(vec![FieldPath::new("input.secret")]);
        let original_error = StructuredMessageError {
            reference,
            class: MessageErrorClass::REFUSED,
            message: "sensitive-payload-value".to_string(),
            operation: MessageErrorOperation::Publish,
            operation_index: None,
            fields: fields.clone(),
            occurred_at: Timestamp::now(),
            node: NodeRef::new(ModelKind::Emitter, named::<ModelName>("calculate")),
            external_code: None,
            retry_after: None,
        };
        let message = RelayMessage {
            key: None,
            record: test_runtime_row([]),
            acks: AckSet::empty(),
        };

        let materialized_state = HashMap::default();
        let scope = MessageErrorProgramScope::new(
            (&message).into(),
            &original_error,
            MessageErrorRemains {
                partial_output: None,
                materialized_state: &materialized_state,
                ingest_metadata: None,
                payload: None,
            },
        );
        let source = scope
            .record(
                ProgramRun {
                    executor: &Executor::default(),
                    now: Timestamp::now(),
                    ack_timing: &SharedRemoteAckTiming::default(),
                },
                &program,
            )
            .await
            .expect_err("a failing error arm SET must stop record construction");
        let failure = source.change_context(MessageErrorHandlingError::record_construction(
            &original_error,
        ));

        let MessageErrorHandlingError::RecordConstruction {
            reference: failed_reference,
            class,
            operation,
            fields: failed_fields,
        } = failure.current_context()
        else {
            panic!("record construction must have its own typed failure: {failure}");
        };
        let Some(MessageErrorProgramError::SideError {
            code: side_code, ..
        }) = failure.downcast_ref::<MessageErrorProgramError>()
        else {
            panic!("the program's failure must stay beneath the record's: {failure:?}");
        };
        assert_eq!(*failed_reference, reference);
        assert_eq!(*class, MessageErrorClass::REFUSED);
        assert_eq!(*operation, MessageErrorOperation::Publish);
        assert_eq!(failed_fields, &fields);
        assert_eq!(*side_code, nervix_vm::ErrorCode::DivisionByZero);
        assert!(!failure.to_string().contains("sensitive-payload-value"));
    }

    /// A condition reads every scope the arm's records read, and holds only when it is true: one
    /// that is null decides nothing about the row, so the arm does not handle it, and one that
    /// cannot be evaluated is a failure of the arm.
    #[nervix_primitives::test]
    async fn a_condition_over_every_scope_of_the_row_holds_only_when_it_is_true() {
        let message = RelayMessage {
            key: None,
            record: test_runtime_row([
                ("amount".to_string(), RuntimeValue::I64(7)),
                ("divisor".to_string(), RuntimeValue::I64(0)),
            ]),
            acks: AckSet::empty(),
        };
        let partial_output =
            test_runtime_row([("total".to_string(), RuntimeValue::I64(41))]).one_row_batch();
        let materialized_state = HashMap::from_iter([(
            "relay_state.profiles.plan".to_string(),
            RuntimeValue::String("pro".to_string()),
        )]);
        let error = StructuredMessageError {
            reference: uuid::Uuid::now_v7(),
            class: MessageErrorClass::REFUSED,
            message: "the destination refused the row".to_string(),
            operation: MessageErrorOperation::Publish,
            operation_index: None,
            fields: SortedSet::from_unsorted(Vec::new()),
            occurred_at: Timestamp::now(),
            node: NodeRef::new(ModelKind::Emitter, named::<ModelName>("calculate")),
            external_code: None,
            retry_after: None,
        };
        let state_schema = test_schema(&[("plan", ParseAsType::String)]);
        let materialized_specs = HashMap::from_iter([(
            named("profiles"),
            RuntimeMaterializedRelaySpec::new(
                state_schema.arrow_schema(),
                VmSchemaSensitivity::default(),
                ResolvedParametrization::unparametrized(),
            ),
        )]);
        let scope = MessageErrorProgramScope::new(
            (&message).into(),
            &error,
            MessageErrorRemains {
                partial_output: Some(&partial_output),
                materialized_state: &materialized_state,
                ingest_metadata: None,
                payload: None,
            },
        );
        let executor = Executor::default();
        let ack_timing = SharedRemoteAckTiming::default();
        let compiled = |source: &str| {
            let lowered = lower_route_construction(
                &RouteConstruction {
                    where_clause: Some(expression(source)),
                    ..RouteConstruction::default()
                },
                SemanticScopePolicy::unavailable(),
            )
            .expect("the test condition lowers");
            compile_message_error_condition(
                &named("calculate"),
                &lowered,
                MessageErrorCompileSchemas {
                    input: Some(test_schema(&[
                        ("amount", ParseAsType::I64),
                        ("divisor", ParseAsType::I64),
                    ])),
                    partial_output: Some(test_schema(&[("total", ParseAsType::I64)])),
                    ..MessageErrorCompileSchemas::default()
                },
                RuntimeVmCompileContext {
                    settings: nervix_vm::VmSettings::default(),
                    available_materialized_streams: &materialized_specs,
                    available_lookups: &HashMap::default(),
                    current_parametrization: &ResolvedParametrization::unparametrized(),
                    udfs: None,
                },
            )
            .expect("the test condition compiles")
        };
        let run = || ProgramRun {
            executor: &executor,
            now: Timestamp::now(),
            ack_timing: &ack_timing,
        };

        for (condition, holds) in [
            (
                "input.amount = 7 AND partial_output.total = 41 AND relay_state.profiles.plan = \
                 'pro' AND error.class = 'refused' AND error.node = 'calculate'",
                true,
            ),
            ("input.amount > 7", false),
            ("error.external_code = '23505'", false),
            ("coalesce(error.external_code, 'none') = 'none'", true),
        ] {
            assert_eq!(
                scope
                    .holds(run(), &compiled(condition))
                    .await
                    .expect("the test condition evaluates"),
                holds,
                "{condition}"
            );
        }
        let failure = scope
            .holds(run(), &compiled("input.amount / input.divisor > 1"))
            .await
            .expect_err("a condition that divides by zero fails");
        assert!(matches!(
            failure.current_context(),
            MessageErrorProgramError::SideError {
                code: nervix_vm::ErrorCode::DivisionByZero,
                ..
            }
        ));
    }
}
