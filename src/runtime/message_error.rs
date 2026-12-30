//! Structured message errors, the failures of handling one, and errors that name no row.
//!
//! Layer: data plane.
//! - **Owns.** Turning one failed record into the typed error its arms are offered, capturing what
//!   the failed operation left of its output, and reporting a failure that names no single row.
//! - **Depends on.** Arrow batches, the VM's outputs and the node's runtime events.
//! - **Must not know.** Scheduled Models, Plexus parsing or which arm handles an error.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use arrow_buffer::BooleanBuffer;
use nervix_primitives::time::uuid_v7;

use super::{emitter_retry::GivenUpStagedRows, vm_compile::RuntimeVmCompileError, *};

#[derive(Debug, thiserror::Error)]
pub(super) enum MessageErrorHandlingError {
    #[error(
        "unparametrized error relay '{}' cannot receive parametrized message error {reference}",
        .relay.as_str()
    )]
    ParametrizedErrorForUnparametrizedRelay {
        relay: RelayName,
        reference: uuid::Uuid,
    },
    #[error(
        "parametrized error relay '{}' cannot receive unparametrized message error {reference}",
        .relay.as_str()
    )]
    UnparametrizedErrorForParametrizedRelay {
        relay: RelayName,
        reference: uuid::Uuid,
    },
    #[error("partial output row {row} is outside batch with {rows} rows")]
    PartialOutputRowOutOfBounds { row: usize, rows: usize },
    #[error("failed to construct a partial-output Arrow batch")]
    PartialOutputArrow {
        #[source]
        source: arrow_schema::ArrowError,
    },
    #[error("failed to construct a partial-output runtime batch: {error:#}")]
    PartialOutputRecord {
        error: error_stack::Report<crate::runtime_schema::RuntimeSchemaError>,
    },
    #[error(
        "error relay '{}' is not instantiated in domain '{}'",
        .relay.as_str(),
        .domain.as_str()
    )]
    ErrorRelayNotInstantiated {
        domain: DomainName,
        relay: RelayName,
    },
    #[error("duplicate prepared message-error route for {} '{}' to relay '{}'", .route.node.kind.as_str(), .route.node.identifier.as_str(), .route.error_relay.as_str())]
    DuplicatePreparedRoute { route: MessageErrorRouteKey },
    /// The route's flush policy does not parse; the setting that does not is beneath.
    #[error("the message-error route for {} '{}' to relay '{}' has an invalid flush policy", .route.node.kind.as_str(), .route.node.identifier.as_str(), .route.error_relay.as_str())]
    FlushPolicy { route: MessageErrorRouteKey },
    #[error(
        "failed to compile the message-error route for {} '{}' in domain '{}' to relay '{}': {error:#}",
        .node.kind.as_str(),
        .node.identifier.as_str(),
        .domain.as_str(),
        .error_relay.as_str()
    )]
    ProgramCompilation {
        domain: DomainName,
        node: NodeRef,
        error_relay: RelayName,
        error: error_stack::Report<RuntimeVmCompileError>,
    },
    #[error(
        "failed to compile the WHERE of error arm {arm} for {} '{}': {error:#}",
        .node.kind.as_str(),
        .node.identifier.as_str()
    )]
    ConditionCompilation {
        node: NodeRef,
        arm: ErrorArmPosition,
        error: error_stack::Report<RuntimeVmCompileError>,
    },
    #[error("failed to evaluate the WHERE of error arm {arm} for message error {reference}")]
    ConditionEvaluation {
        reference: uuid::Uuid,
        class: MessageErrorClass,
        operation: MessageErrorOperation,
        arm: ErrorArmPosition,
    },
    #[error(
        "failed to construct message-error record {reference} for {}",
        .operation.as_ref()
    )]
    RecordConstruction {
        reference: uuid::Uuid,
        class: MessageErrorClass,
        operation: MessageErrorOperation,
        fields: SortedSet<FieldPath>,
    },
    #[error(
        "failed to build the message-error batch for {} '{}' to error relay '{}': {reason}",
        .node.kind.as_str(),
        .node.identifier.as_str(),
        .relay.as_str()
    )]
    BatchConstruction {
        domain: DomainName,
        node: NodeRef,
        relay: RelayName,
        reason: String,
    },
    #[error(
        "error relay '{}' rejected message error from {} '{}'",
        .relay.as_str(),
        .node.kind.as_str(),
        .node.identifier.as_str()
    )]
    RelayRejected {
        domain: DomainName,
        node: NodeRef,
        relay: RelayName,
    },
}

impl MessageErrorHandlingError {
    pub(super) fn record_construction(error: &StructuredMessageError) -> Self {
        Self::RecordConstruction {
            reference: error.reference,
            class: error.class,
            operation: error.operation,
            fields: error.fields.clone(),
        }
    }

    pub(super) fn condition_evaluation(
        error: &StructuredMessageError,
        arm: ErrorArmPosition,
    ) -> Self {
        Self::ConditionEvaluation {
            reference: error.reference,
            class: error.class,
            operation: error.operation,
            arm,
        }
    }
}

pub(super) struct MessageErrorFailure {
    /// The list of arms the failure belongs to, or none for one no list of arms handles.
    pub(super) arms: Option<ErrorArmsSite>,
    pub(super) class: MessageErrorClass,
    pub(super) reason: String,
    pub(super) operation: MessageErrorOperation,
}

pub(super) struct MessageErrorSourceContext<'a> {
    /// The executor of the unit whose operation failed. What the arms' programs and the records
    /// they send take counts for that unit, and is admitted as the node's own work is, also while a
    /// quiesce holds the unit.
    pub(super) executor: &'a Executor,
    pub(super) routing: Option<&'a DomainRoutingSnapshot>,
    pub(super) domain: &'a DomainName,
    pub(super) node_kind: ModelKind,
    pub(super) node: &'a ModelName,
    pub(super) execution_now: Timestamp,
}

impl<'a> MessageErrorSourceContext<'a> {
    /// An operation of `node` that failed at `execution_now` in `branch`.
    pub(super) fn in_branch(
        branch: &'a BranchRuntime,
        node_kind: ModelKind,
        node: &'a ModelName,
        execution_now: Timestamp,
    ) -> Self {
        Self {
            executor: &branch.executor,
            routing: branch.routing_snapshot.as_deref(),
            domain: &branch.domain,
            node_kind,
            node,
            execution_now,
        }
    }
}

impl MessageErrorFailure {
    pub(super) fn new(
        arms: Option<ErrorArmsSite>,
        class: MessageErrorClass,
        reason: String,
        operation: MessageErrorOperation,
    ) -> Self {
        Self {
            arms,
            class,
            reason,
            operation,
        }
    }
}

#[derive(Debug)]
pub(super) enum SingleRecordFilterMapOutcome {
    Filtered,
    Output(RuntimeRow),
    MessageError {
        error: RaisedMessageError,
        partial_output: Option<RuntimeRecordBatch>,
        materialized_state: HashMap<String, RuntimeValue>,
    },
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the caller supplies typed error conversion and the planned route iterator"
    )
)]
/// The error an operation raises: its class, message and operation, before the node that runs the
/// operation names itself on it when it handles the error.
pub(super) fn raised_message_error<Class>(
    execution_now: Timestamp,
    class: Class,
    message: String,
    operation: MessageErrorOperation,
    operation_index: Option<u32>,
    fields: impl IntoIterator<Item = FieldPath>,
) -> RaisedMessageError<Class> {
    RaisedMessageError {
        reference: uuid_v7(),
        class,
        message,
        operation,
        operation_index,
        fields: SortedSet::from_unsorted(fields.into_iter().collect()),
        occurred_at: execution_now,
        external_code: None,
        retry_after: None,
    }
}

pub(super) fn planned_message_error(
    message: RelayMessage,
    error: RaisedMessageError,
    partial_output: Option<RuntimeRecordBatch>,
    materialized_state: HashMap<String, RuntimeValue>,
    execution_now: Timestamp,
) -> PlannedMessageError {
    PlannedMessageError {
        message,
        error,
        partial_output,
        materialized_state,
        execution_now,
    }
}

pub(super) fn preserved_message_error_branch(
    target_parametrization: &ResolvedParametrization,
    incoming: &Option<BranchKey>,
    relay: &RelayName,
    reference: uuid::Uuid,
) -> error_stack::Result<Option<BranchKey>, MessageErrorHandlingError> {
    match (
        target_parametrization.is_unparametrized(),
        incoming.as_ref(),
    ) {
        (true, None) | (false, Some(_)) => Ok(incoming.clone()),
        (true, Some(_)) => Err(error_stack::Report::new(
            MessageErrorHandlingError::ParametrizedErrorForUnparametrizedRelay {
                relay: relay.clone(),
                reference,
            },
        )),
        (false, None) => Err(error_stack::Report::new(
            MessageErrorHandlingError::UnparametrizedErrorForParametrizedRelay {
                relay: relay.clone(),
                reference,
            },
        )),
    }
}

/// The `partial_output` view an error handler sees, for the callers that do not surface a failed
/// capture in the error itself.
///
/// A capture that fails leaves the view absent, which the error record already models as an
/// `Option`, so the recovery is defined rather than improvised. It is logged instead of dropped so
/// that an absent view is never mistaken for a route that had nothing to capture. Callers that put
/// the failure into the error reason call [`vm_partial_output_row_to_runtime_batch`] directly and
/// keep the error.
pub(super) fn captured_partial_output(
    batch: &VmTypedBatch,
    row: usize,
) -> Option<RuntimeRecordBatch> {
    match vm_partial_output_row_to_runtime_batch(batch, row) {
        Ok(partial_output) => Some(partial_output),
        Err(error) => {
            debug!(
                error = %format_args!("{error:#}"),
                row, "failed to capture the partial output view for a message error"
            );
            None
        }
    }
}

/// The `partial_output` view of row `row` of a batch of records already finalized for their codec.
/// A failure to build it leaves the handler without the view, as [`captured_partial_output`] does.
pub(super) fn finalized_partial_output(
    batch: &RuntimeRecordBatch,
    row: usize,
) -> Option<RuntimeRecordBatch> {
    match finalized_partial_output_row(batch, row) {
        Ok(partial_output) => Some(partial_output),
        Err(error) => {
            debug!(
                error = %format_args!("{error:#}"),
                row, "failed to capture the partial output view for a message error"
            );
            None
        }
    }
}

/// Row `row` of a batch of records already finalized for their codec, as the one record of a
/// `partial_output` view with every field optional.
fn finalized_partial_output_row(
    batch: &RuntimeRecordBatch,
    row: usize,
) -> error_stack::Result<RuntimeRecordBatch, MessageErrorHandlingError> {
    let record_batch = batch.batch();
    if row >= record_batch.num_rows() {
        return Err(error_stack::Report::new(
            MessageErrorHandlingError::PartialOutputRowOutOfBounds {
                row,
                rows: record_batch.num_rows(),
            },
        ));
    }
    let mut fields = Vec::with_capacity(record_batch.num_columns());
    let mut columns = Vec::with_capacity(record_batch.num_columns());
    for (field, column) in record_batch
        .schema()
        .fields()
        .iter()
        .zip(record_batch.columns())
    {
        fields.push(StdArc::new(field.as_ref().clone().with_nullable(true)));
        columns.push(column.slice(row, 1));
    }
    partial_output_batch(fields, columns)
}

pub(super) fn vm_partial_output_row_to_runtime_batch(
    batch: &VmTypedBatch,
    row: usize,
) -> error_stack::Result<RuntimeRecordBatch, MessageErrorHandlingError> {
    if row >= batch.row_count() {
        return Err(error_stack::Report::new(
            MessageErrorHandlingError::PartialOutputRowOutOfBounds {
                row,
                rows: batch.row_count(),
            },
        ));
    }
    let mut fields_and_columns = Vec::new();
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let array = match column {
            VmTypedArray::Uninitialized { .. } => continue,
            column => column.to_array_ref().slice(row, 1),
        };
        let field_name = field
            .name()
            .strip_prefix("output.")
            .unwrap_or(field.name())
            .to_string();
        fields_and_columns.push((
            StdArc::new(arrow_schema::Field::new(
                field_name,
                field.data_type().clone(),
                true,
            )),
            array,
        ));
    }
    let (fields, columns): (Vec<_>, Vec<_>) = fields_and_columns.into_iter().unzip();
    partial_output_batch(fields, columns)
}

/// The one-record `partial_output` batch of `fields`, whose `columns` each hold that record's
/// value. Its row count is explicit, so a view without fields still holds its record.
pub(super) fn partial_output_batch(
    fields: Vec<arrow_schema::FieldRef>,
    columns: Vec<ArrayRef>,
) -> error_stack::Result<RuntimeRecordBatch, MessageErrorHandlingError> {
    let schema = StdArc::new(arrow_schema::Schema::new(fields));
    let record_batch = RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .map_err(|source| {
        error_stack::Report::new(MessageErrorHandlingError::PartialOutputArrow { source })
    })?;
    RuntimeRecordBatch::from_record_batch(schema, record_batch).map_err(|error| {
        error_stack::Report::new(MessageErrorHandlingError::PartialOutputRecord { error })
    })
}

/// The rows of one VM output batch whose required output fields are uninitialized or null.
///
/// The rows are found once for the batch, as one OR of the required columns' inverted validity
/// bitmaps, so a batch whose required fields all hold values does no per-row work, and the fields
/// are named only for a row that lacks one.
pub(super) struct InvalidOutputRows<'a> {
    batch: &'a VmTypedBatch,
    rows: Option<BooleanBuffer>,
}

impl<'a> InvalidOutputRows<'a> {
    pub(super) fn new(batch: &'a VmTypedBatch) -> Self {
        Self {
            batch,
            rows: batch.rows_missing_required_values(),
        }
    }

    /// The required output fields that are uninitialized or null on `row`, in schema order, and
    /// none for a row that holds every one.
    pub(super) fn fields(&self, row: usize) -> Vec<FieldPath> {
        let Some(rows) = &self.rows else {
            return Vec::new();
        };
        if !rows.value(row) {
            return Vec::new();
        }
        let mut invalid_fields = Vec::new();
        let schema = self.batch.schema();
        for (field, column) in schema.fields().iter().zip(self.batch.columns()) {
            if field.is_nullable() {
                continue;
            }
            if Self::holds_no_value(column, row) {
                invalid_fields.push(FieldPath::new(format!(
                    "output.{}",
                    field.name().strip_prefix("output.").unwrap_or(field.name())
                )));
            }
        }
        invalid_fields
    }

    fn holds_no_value(column: &VmTypedArray, row: usize) -> bool {
        match column {
            VmTypedArray::Uninitialized { .. } => true,
            VmTypedArray::UInt8(array) => array.is_null(row),
            VmTypedArray::Int8(array) => array.is_null(row),
            VmTypedArray::UInt16(array) => array.is_null(row),
            VmTypedArray::Int16(array) => array.is_null(row),
            VmTypedArray::UInt32(array) => array.is_null(row),
            VmTypedArray::Int32(array) => array.is_null(row),
            VmTypedArray::UInt64(array) => array.is_null(row),
            VmTypedArray::Int64(array) => array.is_null(row),
            VmTypedArray::Float32(array) => array.is_null(row),
            VmTypedArray::Float64(array) => array.is_null(row),
            VmTypedArray::Boolean(array) => array.is_null(row),
            VmTypedArray::Utf8(array) => array.is_null(row),
            VmTypedArray::Binary(array) => array.is_null(row),
            VmTypedArray::Datetime(array) => array.is_null(row),
            VmTypedArray::Duration(array) => array.is_null(row),
            VmTypedArray::Decimal128(array) => array.is_null(row),
            VmTypedArray::Decimal256(array) => array.is_null(row),
            VmTypedArray::Generic(array) => array.is_null(row),
        }
    }
}

impl Runtime {
    /// Handles the error of one row that failed for `failure`, offering it to the arms of the list
    /// the failure names.
    pub(in crate::runtime) async fn handle_message_error(
        &self,
        context: MessageErrorSourceContext<'_>,
        message: RelayMessage,
        failure: MessageErrorFailure,
    ) {
        let MessageErrorSourceContext {
            executor,
            routing,
            domain,
            node_kind,
            node,
            execution_now,
        } = context;
        let MessageErrorFailure {
            arms,
            class,
            reason,
            operation,
        } = failure;
        self.handle_structured_message_error(MessageErrorHandling {
            executor,
            routing,
            domain,
            node_kind,
            node,
            arms,
            message,
            error: raised_message_error(
                execution_now,
                class,
                reason,
                operation,
                None,
                std::iter::empty(),
            ),
            partial_output: None,
            materialized_state: HashMap::default(),
            ingest_metadata: None,
            execution_now,
        })
        .await;
    }

    /// Reports a failure of `node` that names no row and ended work holding `acks`, and refuses
    /// every one of them: no error arm is offered a failure that names a batch.
    ///
    /// The report names the node and its domain, so `error` begins at the failure itself. Its
    /// whole chain is rendered here, once: the runtime event and every negative acknowledgement
    /// carry it after the node's name, and the log records it beside the node's fields.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies typed error conversion and the planned route iterator"
        )
    )]
    pub(in crate::runtime) fn handle_batch_failure_for_acks<'a, C: error_stack::Context>(
        &self,
        domain: &DomainName,
        node: &NodeRef,
        acks: impl IntoIterator<Item = &'a AckSet>,
        class: MessageErrorClass,
        error: &Report<C>,
    ) {
        let report = self.report_batch_failure(domain, node, class, error);
        for ack in acks {
            ack.no_ack(report.clone());
        }
    }

    /// Reports a failure that names no row the way [`Self::handle_batch_failure_for_acks`] does,
    /// for the acknowledgements an emitter's connector retained for rows it staged and then
    /// dropped: the host no longer holds those rows, so no message error can name them.
    pub(in crate::runtime) fn handle_batch_failure_for_staged_acks<C: error_stack::Context>(
        &self,
        domain: &DomainName,
        node: &NodeRef,
        staged: &[GivenUpStagedRows],
        class: MessageErrorClass,
        error: &Report<C>,
    ) {
        let report = self.report_batch_failure(domain, node, class, error);
        for rows in staged {
            rows.reject(report.clone());
        }
    }

    /// Reports a failure of `node` that names no row, as a runtime event carrying its class and
    /// node and as a log entry, and returns the report every negative acknowledgement of the
    /// failed work carries.
    pub(in crate::runtime) fn report_batch_failure<C: error_stack::Context>(
        &self,
        domain: &DomainName,
        node: &NodeRef,
        class: MessageErrorClass,
        error: &Report<C>,
    ) -> String {
        self.report_batch_failure_reason(domain, node, class, &format!("{error:#}"))
    }

    /// Reports a failure of `node` that names no row, which the connector that owns it describes in
    /// `reason`, the way [`Self::report_batch_failure`] does.
    pub(in crate::runtime) fn report_batch_failure_reason(
        &self,
        domain: &DomainName,
        node: &NodeRef,
        class: MessageErrorClass,
        reason: &str,
    ) -> String {
        let report = format!(
            "{} '{}' batch failure in domain '{}': {}",
            node.kind.as_str(),
            node.identifier.as_str(),
            domain.as_str(),
            reason
        );
        self.inner.events.report_node_error(
            report.clone(),
            ReportedError {
                class,
                node: node.clone(),
            },
        );
        warn!(
            domain = domain.as_str(),
            node_kind = node.kind.as_str(),
            node = node.identifier.as_str(),
            error_class = class.as_str(),
            reason = %reason,
            "runtime node failed a batch"
        );
        report
    }

    /// Reports a failure inside a node's own processing that ended work holding `acks`, and fails
    /// every one of them. No policy can recover this work, so it is never acknowledged.
    ///
    /// The report names the node and its domain, so `error` begins at the failure itself. Its
    /// whole chain is rendered here, once: the runtime event and every negative acknowledgement
    /// carry it after the node's name, and the log records it beside the node's fields.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies typed error conversion and the planned route iterator"
        )
    )]
    pub(in crate::runtime) fn handle_internal_processor_error_for_acks<
        'a,
        C: error_stack::Context,
    >(
        &self,
        domain: &DomainName,
        node_kind: ModelKind,
        node: impl Into<ModelName>,
        acks: impl IntoIterator<Item = &'a AckSet>,
        error: &Report<C>,
    ) {
        let node = node.into();
        let reason = format!("{error:#}");
        let report = format!(
            "{} '{}' internal error in domain '{}': {}",
            node_kind.as_str(),
            node.as_str(),
            domain.as_str(),
            reason
        );
        // A failure inside the node's own processing is Nervix breaking its contract.
        self.inner.events.report_node_error(
            report.clone(),
            ReportedError {
                class: MessageErrorClass::INTERNAL,
                node: NodeRef::new(node_kind, node.clone()),
            },
        );
        warn!(
            domain = domain.as_str(),
            node_kind = node_kind.as_str(),
            node = node.as_str(),
            error_class = MessageErrorClass::INTERNAL.as_str(),
            reason = %reason,
            "runtime processor handled internal error"
        );
        for ack in acks {
            ack.no_ack(report.clone());
        }
    }

    /// Offers every error a plan recorded, one for each row a program of the node itself rejected,
    /// to the node's own arms, for a node a drop can destroy while one of them waits.
    ///
    /// Once `node_drop` is requested no further error is offered: the row an arm still held and
    /// every row behind it are released as done, each counted once.
    pub(in crate::runtime) async fn handle_planned_message_errors_until_dropped(
        &self,
        executor: &Executor,
        routing: &DomainRoutingSnapshot,
        domain: &DomainName,
        node: NodeRef,
        errors: Vec<PlannedMessageError>,
        node_drop: &mut NodeDrop,
    ) {
        let mut errors = errors.into_iter();
        while let Some(error) = errors.next() {
            nervix_primitives::task::consume_budget().await;
            if node_drop.is_requested() {
                node_drop.release_shares([&error.message.acks]);
                node_drop.release_planned_errors(errors);
                return;
            }
            let outcome = self
                .handle_structured_message_error_until_dropped(
                    MessageErrorHandling {
                        executor,
                        routing: Some(routing),
                        domain,
                        node_kind: node.kind,
                        node: &node.identifier,
                        arms: Some(ErrorArmsSite::Node),
                        message: error.message,
                        error: error.error,
                        partial_output: error.partial_output,
                        materialized_state: error.materialized_state,
                        ingest_metadata: None,
                        execution_now: error.execution_now,
                    },
                    node_drop.requested(),
                )
                .await;
            if outcome == MessageErrorOutcome::Dropped {
                // The handling released its row's shares itself.
                node_drop.count_released(1);
                node_drop.release_planned_errors(errors);
                return;
            }
        }
    }

    /// Offers every error a plan recorded, one for each row its program rejected, to the arms of
    /// the list they belong to.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies typed error conversion and the planned route iterator"
        )
    )]
    pub(in crate::runtime) async fn handle_planned_message_errors(
        &self,
        executor: &Executor,
        routing: Option<&DomainRoutingSnapshot>,
        domain: &DomainName,
        node: NodeRef,
        arms: Option<ErrorArmsSite>,
        errors: Vec<PlannedMessageError>,
    ) {
        for error in errors {
            nervix_primitives::task::consume_budget().await;
            self.handle_structured_message_error(MessageErrorHandling {
                executor,
                routing,
                domain,
                node_kind: node.kind,
                node: &node.identifier,
                arms,
                message: error.message,
                error: error.error,
                partial_output: error.partial_output,
                materialized_state: error.materialized_state,
                ingest_metadata: None,
                execution_now: error.execution_now,
            })
            .await;
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{FieldPath, MessageErrorOperation, ParseAsType, Timestamp};

    use super::*;
    use crate::{
        runtime::{events::RuntimeErrorEvent, message_error_program::MessageErrorProgramError},
        runtime_ack::{AckOutcome, AckSet},
        runtime_schema::{RuntimeValue, test_runtime_row},
    };

    #[nervix_primitives::test]
    async fn runtime_report_chain_partial_output_logs() {
        use meticulous::ResultExt as _;

        use crate::runtime::report_observer::ReportLogObserver;

        let schema = StdArc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "output.total",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let vm = VmTypedBatch::try_new(
            schema,
            vec![VmTypedArray::Int64(arrow_array::Int64Array::from(vec![1]))],
        )
        .assured("the test VM batch has one initialized I64 column");
        let finalized = test_runtime_row([("total".into(), RuntimeValue::I64(1))]).one_row_batch();
        let mut logs = ReportLogObserver::new();
        logs.observe(async {
            assert!(captured_partial_output(&vm, 1).is_none());
            assert!(finalized_partial_output(&finalized, 1).is_none());
        })
        .await;
        for _ in 0..2 {
            let record = logs.next("failed to capture the partial output view for a message error");
            assert_eq!(
                record.fields["error"],
                "partial output row 1 is outside batch with 1 rows"
            );
            assert_eq!(record.fields["row"], "1");
        }
    }

    #[test]
    fn runtime_report_chain_partial_output_arrow_names_the_source_once() {
        let report = Report::new(MessageErrorHandlingError::PartialOutputArrow {
            source: arrow_schema::ArrowError::InvalidArgumentError("invalid columns".into()),
        });
        assert_eq!(
            format!("{report:#}"),
            "failed to construct a partial-output Arrow batch: Invalid argument error: invalid \
             columns"
        );
    }

    #[test]
    fn runtime_report_chain_partial_output_record_keeps_its_arrow_source_once() {
        let report = Report::new(MessageErrorHandlingError::PartialOutputRecord {
            error: Report::new(crate::runtime_schema::RuntimeSchemaError::ArrowOperation {
                operation: crate::runtime_schema::RuntimeSchemaOperation::FinishBatch,
                source: arrow_schema::ArrowError::InvalidArgumentError("invalid columns".into()),
            }),
        });
        assert_eq!(
            format!("{report:#}"),
            "failed to construct a partial-output runtime batch: failed to finish an Arrow batch: \
             Invalid argument error: invalid columns"
        );
    }

    #[test]
    fn runtime_report_chain_record_construction_keeps_nested_reports() {
        let error = raised_message_error(
            Timestamp::from_unix_nanos(1),
            MessageErrorClass::EVALUATION,
            "sensitive original payload".into(),
            MessageErrorOperation::Set,
            None,
            [],
        )
        .attributed_to(NodeRef::new(
            ModelKind::Junction,
            named::<ModelName>("calculate"),
        ));
        let source = Report::new(
            crate::runtime_schema::RuntimeSchemaError::ColumnCountMismatch {
                expected: 2,
                found: 1,
            },
        )
        .change_context(crate::runtime_schema::RuntimeSchemaError::VmOperation {
            operation: crate::runtime_schema::RuntimeVmOperation::BuildInputBatch,
        });
        let report = source
            .change_context(MessageErrorProgramError::InputProjection)
            .change_context(MessageErrorHandlingError::record_construction(&error));
        assert_eq!(
            format!("{report:#}"),
            format!(
                "failed to construct message-error record {} for set: failed to project the error \
                 arm VM input: failed to build a VM input batch: Arrow batch has 1 columns for 2 \
                 schema fields",
                error.reference
            )
        );
    }

    /// A failure that names no row renders the report it is given once: the event and every
    /// negative acknowledgement carry its whole chain after the node's kind, name and domain.
    #[nervix_primitives::test]
    async fn failures_without_a_row_render_the_report_they_are_given_once() {
        let runtime = Runtime::default();
        let mut events = runtime.subscribe_events();
        let domain = domain("orders");
        let failure = || {
            Report::new(super::super::relay_batch::RelayRecordBatchError::EmptyMessages)
                .change_context(RouteOutputError::Concatenate {
                    relay: named("totals"),
                })
        };
        let chain = "failed to concatenate buffered output for relay 'totals': a relay batch must \
                     contain at least one message";

        let (internal_acks, internal_completion) = AckSet::root();
        runtime.handle_internal_processor_error_for_acks(
            &domain,
            ModelKind::Junction,
            named::<ModelName>("route_totals"),
            [&internal_acks],
            &failure(),
        );
        let internal_report =
            format!("junction 'route_totals' internal error in domain 'orders': {chain}");
        let RuntimeEvent::Error(event) = events
            .recv()
            .await
            .expect("an internal error is reported to the node's observers");
        assert_eq!(
            event,
            RuntimeErrorEvent {
                message: internal_report.clone(),
                error: Some(ReportedError {
                    class: MessageErrorClass::INTERNAL,
                    node: NodeRef::new(ModelKind::Junction, named::<ModelName>("route_totals")),
                }),
            }
        );
        assert_eq!(
            internal_completion.wait().await,
            AckOutcome::NoAck(internal_report)
        );

        let (batch_acks, batch_completion) = AckSet::root();
        runtime.handle_batch_failure_for_acks(
            &domain,
            &NodeRef::new(ModelKind::Ingestor, named::<ModelName>("intake")),
            [&batch_acks],
            MessageErrorClass::CODEC,
            &failure(),
        );
        let batch_report = format!("ingestor 'intake' batch failure in domain 'orders': {chain}");
        let RuntimeEvent::Error(event) = events
            .recv()
            .await
            .expect("a batch failure is reported to the node's observers");
        assert_eq!(
            event,
            RuntimeErrorEvent {
                message: batch_report.clone(),
                error: Some(ReportedError {
                    class: MessageErrorClass::CODEC,
                    node: NodeRef::new(ModelKind::Ingestor, named::<ModelName>("intake")),
                }),
            }
        );
        assert_eq!(
            batch_completion.wait().await,
            AckOutcome::NoAck(batch_report)
        );
    }

    /// Staged rows an emitter gave up hold no row a message error could name, so the
    /// acknowledgements its connector retained are rejected with the reported failure, which an
    /// event announces with its class and node.
    #[nervix_primitives::test]
    async fn staged_rows_given_up_are_reported_and_refused() {
        use meticulous::ResultExt as _;

        let runtime = Runtime::default();
        let mut events = runtime.subscribe_events();
        let domain = domain("orders");
        let node = NodeRef::new(ModelKind::Emitter, named::<ModelName>("lake"));
        let failure = Report::new(super::super::emitter_task::EmitterRuntimeError::CommitGivenUp)
            .attach_printable("gave up after 0s of retries: the catalog refused the connection");

        let (staged, staged_completion) = AckSet::root();
        runtime.handle_batch_failure_for_staged_acks(
            &domain,
            &node,
            &[GivenUpStagedRows::new(
                nervix_connector::EmitterRecordAcknowledgements::new(staged),
                1,
            )],
            MessageErrorClass::UNAVAILABLE,
            &failure,
        );
        let RuntimeEvent::Error(event) = events
            .recv()
            .await
            .assured("a batch failure is reported to the node's observers");
        assert_eq!(
            event.error,
            Some(ReportedError {
                class: MessageErrorClass::UNAVAILABLE,
                node: node.clone(),
            })
        );
        assert!(
            event
                .message
                .starts_with("emitter 'lake' batch failure in domain 'orders': "),
            "{}",
            event.message
        );
        assert_eq!(
            staged_completion.wait().await,
            AckOutcome::NoAck(event.message)
        );
    }

    #[test]
    fn invalid_output_rows_name_required_fields_only_on_rows_that_lack_them() {
        let schema = StdArc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("output.total", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("label", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new("note", arrow_schema::DataType::Utf8, true),
        ]));
        let rows = 70;
        let totals =
            arrow_array::Int64Array::from_iter((0..rows).map(|row| (row != 2).then_some(1)));
        let labels = arrow_array::StringArray::from_iter(
            (0..rows).map(|row| (row % 65 != 2).then_some("l")),
        );
        let notes = arrow_array::StringArray::from_iter((0..rows).map(|_| None::<&str>));
        let batch = VmTypedBatch::try_new(
            schema.clone(),
            vec![
                VmTypedArray::Int64(totals),
                VmTypedArray::Utf8(labels),
                VmTypedArray::Utf8(notes.clone()),
            ],
        )
        .expect("the test columns match the test schema");

        let invalid = InvalidOutputRows::new(&batch);

        assert_eq!(
            invalid.fields(2),
            [
                FieldPath::new("output.total"),
                FieldPath::new("output.label")
            ]
        );
        assert_eq!(invalid.fields(67), [FieldPath::new("output.label")]);
        for row in (0..rows).filter(|row| ![2, 67].contains(row)) {
            assert!(invalid.fields(row).is_empty(), "row {row}");
        }

        let complete = VmTypedBatch::try_new(
            schema.clone(),
            vec![
                VmTypedArray::Int64(arrow_array::Int64Array::from(vec![1; 70])),
                VmTypedArray::Utf8(arrow_array::StringArray::from(vec!["l"; 70])),
                VmTypedArray::Utf8(notes),
            ],
        )
        .expect("the test columns match the test schema");
        let complete = InvalidOutputRows::new(&complete);
        assert!(complete.rows.is_none());
        assert!(complete.fields(0).is_empty());

        let unset = VmTypedBatch::try_new(
            schema,
            vec![
                VmTypedArray::Int64(arrow_array::Int64Array::from(vec![1, 2])),
                VmTypedArray::uninitialized(arrow_schema::DataType::Utf8, 2),
                VmTypedArray::uninitialized(arrow_schema::DataType::Utf8, 2),
            ],
        )
        .expect("the test columns match the test schema");
        let unset = InvalidOutputRows::new(&unset);
        assert_eq!(unset.fields(0), [FieldPath::new("output.label")]);
        assert_eq!(unset.fields(1), [FieldPath::new("output.label")]);
    }

    #[test]
    fn partial_output_capture_rejects_an_out_of_bounds_row() {
        let schema = test_schema(&[("result", ParseAsType::I64)]);
        let batch = vm_input_from_test_rows(
            &[test_runtime_row([(
                "result".to_string(),
                RuntimeValue::I64(7),
            )])],
            &schema.arrow_schema(),
        )
        .expect("test VM input should build");

        let error = vm_partial_output_row_to_runtime_batch(&batch, 1)
            .expect_err("a row outside the VM batch must fail");

        assert!(matches!(
            error.current_context(),
            MessageErrorHandlingError::PartialOutputRowOutOfBounds { row: 1, rows: 1 }
        ));
    }

    #[test]
    fn a_finalized_record_is_captured_alone_with_every_field_optional() {
        let schema = test_schema(&[("result", ParseAsType::I64)]);
        let mut messages = Vec::new();
        for result in [7, 8] {
            messages.push(RelayMessage {
                key: None,
                record: test_runtime_row([("result".to_string(), RuntimeValue::I64(result))]),
                acks: AckSet::empty(),
            });
        }
        let finalized = RelayRecordBatch::from_messages(schema, messages)
            .expect("the test rows match the test schema");

        let Ok(captured) = finalized_partial_output_row(&finalized.batch, 1) else {
            panic!("row 1 is inside the batch");
        };

        assert_eq!(captured.batch().num_rows(), 1);
        let field = captured.batch().schema().field(0).clone();
        assert_eq!(field.name(), "result");
        assert!(field.is_nullable());
        let results = captured
            .batch()
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .expect("the captured result keeps its I64 column");
        assert_eq!(results.value(0), 8);

        let Err(error) = finalized_partial_output_row(&finalized.batch, 2) else {
            panic!("row 2 is outside the batch");
        };
        assert!(matches!(
            error.current_context(),
            MessageErrorHandlingError::PartialOutputRowOutOfBounds { row: 2, rows: 2 }
        ));
        assert!(finalized_partial_output(&finalized.batch, 2).is_none());
    }

    #[test]
    fn message_error_routes_preserve_branch_identity_without_reconstruction() {
        let incoming = string_branch_key("tenant", "acme");
        let relay = named("processing_errors");
        let reference = uuid::Uuid::now_v7();
        let parametrization = test_parametrization(&[("tenant", ParseAsType::String)]);
        let unparametrized = ResolvedParametrization::unparametrized();

        assert_eq!(
            preserved_message_error_branch(&parametrization, &incoming, &relay, reference,)
                .expect("matching parametrized error route should preserve its key"),
            incoming
        );
        assert!(
            preserved_message_error_branch(&unparametrized, &incoming, &relay, reference)
                .expect_err("unparametrized error relay must reject a branch")
                .to_string()
                .contains("cannot receive parametrized message error")
        );
        assert!(
            preserved_message_error_branch(&parametrization, &None, &relay, reference,)
                .expect_err("parametrized error relay must reject unparametrized execution")
                .to_string()
                .contains("cannot receive unparametrized message error")
        );
    }
}
