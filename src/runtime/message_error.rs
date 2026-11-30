//! Structured message-error execution and failure classification.
//!
//! Layer: data plane.
//! - **Owns.** Turning one failed record into the typed error context and executing its prepared
//!   route program without recursively handling a failure in that handler.
//! - **Depends on.** Bound error-route plans, Arrow batches, the VM and relay delivery.
//! - **Must not know.** Scheduled Models, Plexus parsing or route selection from declarations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use arrow_buffer::BooleanBuffer;

use super::{vm_compile::RuntimeVmCompileError, *};

#[derive(Debug, thiserror::Error)]
pub(super) enum MessageErrorRecordConstructionError {
    #[error("failed to compute message-error lookup columns: {error:#}")]
    LookupColumns {
        error: error_stack::Report<crate::runtime_schema::RuntimeSchemaError>,
    },
    #[error("failed to project the message-error VM input: {error:#}")]
    InputProjection {
        error: error_stack::Report<crate::runtime_schema::RuntimeSchemaError>,
    },
    #[error("message-error SET execution failed: {report:#}")]
    Execution {
        report: error_stack::Report<nervix_vm::RuntimeError>,
    },
    #[error("message-error SET produced {rows} rows for one error")]
    RowCount { rows: usize },
    #[error("message-error SET recorded {} at {span}", .code.as_str())]
    SideError {
        code: nervix_vm::ErrorCode,
        span: VmSpan,
    },
    #[error("failed to project the message-error output: {error:#}")]
    OutputProjection {
        error: error_stack::Report<crate::runtime_schema::RuntimeSchemaError>,
    },
    #[error("failed to materialize the message-error output row: {error:#}")]
    OutputRow {
        error: error_stack::Report<crate::runtime_schema::RuntimeSchemaError>,
    },
}

#[derive(Debug, thiserror::Error)]
pub(super) enum MessageErrorHandlingError {
    #[error(
        "unparametrized DLQ relay '{}' cannot receive parametrized message error {reference}",
        .relay.as_str()
    )]
    ParametrizedErrorForUnparametrizedRelay {
        relay: RelayName,
        reference: uuid::Uuid,
    },
    #[error(
        "parametrized DLQ relay '{}' cannot receive unparametrized message error {reference}",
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
    #[error("domain '{}' is not instantiated", .domain.as_str())]
    DomainNotInstantiated { domain: DomainName },
    #[error(
        "DLQ relay '{}' is not instantiated in domain '{}'",
        .relay.as_str(),
        .domain.as_str()
    )]
    DlqRelayNotInstantiated {
        domain: DomainName,
        relay: RelayName,
    },
    #[error("message-error route is not prepared for {} '{}' to relay '{}'", .route.node.kind.as_str(), .route.node.identifier.as_str(), .route.error_relay.as_str())]
    PreparedRouteUnavailable { route: MessageErrorRouteKey },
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
        "failed to construct message-error record {reference} for {}",
        .operation.as_ref()
    )]
    RecordConstruction {
        reference: uuid::Uuid,
        class: MessageErrorClass,
        operation: MessageErrorOperation,
        fields: SortedSet<FieldPath>,
        #[source]
        source: MessageErrorRecordConstructionError,
    },
    #[error(
        "failed to build the message-error batch for {} '{}' to DLQ relay '{}': {reason}",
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
        "DLQ relay '{}' rejected message error from {} '{}'",
        .relay.as_str(),
        .node.kind.as_str(),
        .node.identifier.as_str()
    )]
    RelayRejected {
        domain: DomainName,
        node: NodeRef,
        relay: RelayName,
    },
    #[error(
        "message-error route for {} '{}' to relay '{}' is stopped",
        .route.node.kind.as_str(),
        .route.node.identifier.as_str(),
        .route.error_relay.as_str()
    )]
    DeliveryStopped { route: MessageErrorRouteKey },
}

impl MessageErrorHandlingError {
    fn record_construction(
        error: &StructuredMessageError,
        source: MessageErrorRecordConstructionError,
    ) -> error_stack::Report<Self> {
        error_stack::Report::new(Self::RecordConstruction {
            reference: error.reference,
            class: error.class,
            operation: error.operation,
            fields: error.fields.clone(),
            source,
        })
    }
}

pub(super) struct MessageErrorContext<'a> {
    pub(super) routing: Option<&'a DomainRoutingSnapshot>,
    pub(super) domain: &'a DomainName,
    pub(super) node_kind: ModelKind,
    pub(super) node: &'a ModelName,
    pub(super) source_route: Option<&'a RelayName>,
    pub(super) message: &'a RelayMessage,
    pub(super) error: &'a StructuredMessageError,
    pub(super) partial_output: Option<&'a RuntimeRecordBatch>,
    pub(super) materialized_state: &'a HashMap<String, RuntimeValue>,
    pub(super) ingest_metadata: Option<&'a IngestFilterMapMetadata>,
    pub(super) execution_now: Timestamp,
}

pub(super) struct MessageErrorHandling<'a> {
    pub(super) routing: Option<&'a DomainRoutingSnapshot>,
    pub(super) domain: &'a DomainName,
    pub(super) node_kind: ModelKind,
    pub(super) node: &'a ModelName,
    pub(super) source_route: Option<&'a RelayName>,
    pub(super) policy: &'a MessageErrorPolicy,
    pub(super) message: RelayMessage,
    /// The error the failed operation raised, which this handling attributes to the node.
    pub(super) error: RaisedMessageError,
    pub(super) partial_output: Option<RuntimeRecordBatch>,
    pub(super) materialized_state: HashMap<String, RuntimeValue>,
    pub(super) ingest_metadata: Option<IngestFilterMapMetadata>,
    pub(super) execution_now: Timestamp,
}

pub(super) struct MessageErrorFailure {
    pub(super) source_route: Option<RelayName>,
    pub(super) class: MessageErrorClass,
    pub(super) reason: String,
    pub(super) operation: MessageErrorOperation,
}

pub(super) struct MessageErrorSourceContext<'a> {
    pub(super) routing: Option<&'a DomainRoutingSnapshot>,
    pub(super) domain: &'a DomainName,
    pub(super) node_kind: ModelKind,
    pub(super) node: &'a ModelName,
    pub(super) execution_now: Timestamp,
}

impl MessageErrorFailure {
    pub(super) fn new(
        source_route: Option<&RelayName>,
        class: MessageErrorClass,
        reason: String,
        operation: MessageErrorOperation,
    ) -> Self {
        Self {
            source_route: source_route.cloned(),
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
        reference: uuid::Uuid::now_v7(),
        class,
        message,
        operation,
        operation_index,
        fields: SortedSet::from_unsorted(fields.into_iter().collect()),
        occurred_at: execution_now,
        external_code: None,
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
fn partial_output_batch(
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
            VmTypedArray::Generic(array) => array.is_null(row),
        }
    }
}

impl Runtime {
    pub(in crate::runtime) async fn handle_message_error(
        &self,
        context: MessageErrorSourceContext<'_>,
        policies: &ErrorPolicies,
        message: RelayMessage,
        failure: MessageErrorFailure,
    ) {
        let MessageErrorSourceContext {
            routing,
            domain,
            node_kind,
            node,
            execution_now,
        } = context;
        let MessageErrorFailure {
            source_route,
            class,
            reason,
            operation,
        } = failure;
        self.handle_structured_message_error(MessageErrorHandling {
            routing,
            domain,
            node_kind,
            node,
            source_route: source_route.as_ref(),
            policy: &policies.message,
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

    pub(in crate::runtime) async fn handle_message_error_with_policy(
        &self,
        context: MessageErrorSourceContext<'_>,
        policy: &MessageErrorPolicy,
        message: RelayMessage,
        failure: MessageErrorFailure,
    ) {
        let MessageErrorSourceContext {
            routing,
            domain,
            node_kind,
            node,
            execution_now,
        } = context;
        let MessageErrorFailure {
            source_route,
            class,
            reason,
            operation,
        } = failure;
        self.handle_structured_message_error(MessageErrorHandling {
            routing,
            domain,
            node_kind,
            node,
            source_route: source_route.as_ref(),
            policy,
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

    pub(in crate::runtime) async fn handle_structured_message_error(
        &self,
        handling: MessageErrorHandling<'_>,
    ) {
        let MessageErrorHandling {
            routing,
            domain,
            node_kind,
            node,
            source_route,
            policy,
            message,
            error,
            partial_output,
            materialized_state,
            ingest_metadata,
            execution_now,
        } = handling;
        // The node that ran the operation names itself on the error it raised.
        let error = error.attributed_to(NodeRef::new(node_kind, node.clone()));
        // The domain's routing resolved every node's counters when its revision was installed; a
        // node without routing cannot run, so it handles no error to count.
        if let Some(counters) = routing.and_then(|routing| routing.message_errors.node(&error.node))
        {
            counters.count(error.class, error.operation);
        }
        match policy {
            MessageErrorPolicy::Ignore => {
                message.acks.ack_success();
            }
            MessageErrorPolicy::Log => {
                self.inner.events.report_node_error(
                    format!(
                        "{} '{}' message error in domain '{}': {}",
                        node_kind.as_str(),
                        node.as_str(),
                        domain.as_str(),
                        error.message
                    ),
                    error.reported(),
                );
                warn!(
                    domain = domain.as_str(),
                    node_kind = node_kind.as_str(),
                    node = node.as_str(),
                    error_reference = %error.reference,
                    error_class = error.class.as_str(),
                    error_operation = error.operation.as_ref(),
                    reason = %error.message,
                    "runtime node handled message error"
                );
                message.acks.no_ack(error.message);
            }
            MessageErrorPolicy::Dlq { relay, .. } => {
                let context = MessageErrorContext {
                    routing,
                    domain,
                    node_kind,
                    node,
                    source_route,
                    message: &message,
                    error: &error,
                    partial_output: partial_output.as_ref(),
                    materialized_state: &materialized_state,
                    ingest_metadata: ingest_metadata.as_ref(),
                    execution_now,
                };
                if let Err(dispatch_error) =
                    self.dispatch_message_error_to_dlq(context, relay).await
                {
                    let reason = format!("{dispatch_error:#}");
                    // The event is the only witness left of the error the route could not deliver,
                    // so it carries that error's class and node.
                    self.inner.events.report_node_error(
                        format!(
                            "{} '{}' failed to dispatch message error {} to DLQ '{}' in domain \
                             '{}': {reason}",
                            node_kind.as_str(),
                            node.as_str(),
                            error.reference,
                            relay.as_str(),
                            domain.as_str(),
                        ),
                        error.reported(),
                    );
                    message.acks.no_ack(format!(
                        "{} '{}' failed to dispatch message error {} to DLQ '{}': {reason}",
                        node_kind.as_str(),
                        node.as_str(),
                        error.reference,
                        relay.as_str(),
                    ));
                }
            }
        }
    }

    /// Applies a node's `ON GENERAL ERROR` policy to a failure that ended work holding `acks`.
    ///
    /// The policy names the node and its domain, so `error` begins at the failure itself. Its
    /// whole chain is rendered here, once: the runtime event and every negative acknowledgement
    /// carry it after the node's name, and the log records it beside the node's fields.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies typed error conversion and the planned route iterator"
        )
    )]
    pub(in crate::runtime) fn handle_general_error_for_acks<'a, C: error_stack::Context>(
        &self,
        domain: &DomainName,
        node: &NodeRef,
        policies: &ErrorPolicies,
        acks: impl IntoIterator<Item = &'a AckSet>,
        class: MessageErrorClass,
        error: &Report<C>,
    ) {
        match policies.general {
            GeneralErrorPolicy::Ignore => {
                for ack in acks {
                    ack.ack_success();
                }
            }
            GeneralErrorPolicy::Log => {
                let report = self.report_general_error(domain, node, class, error);
                for ack in acks {
                    ack.no_ack(report.clone());
                }
            }
        }
    }

    /// Applies a node's general error policy to the acknowledgements an emitter's connector
    /// retained for rows it staged and then dropped, as it does to an [`AckSet`] a failed batch
    /// held: the host no longer holds those rows, so no message error can name them.
    pub(in crate::runtime) fn handle_general_error_for_staged_acks<C: error_stack::Context>(
        &self,
        domain: &DomainName,
        node: &NodeRef,
        policies: &ErrorPolicies,
        acks: &[nervix_connector::EmitterRecordAcknowledgements],
        class: MessageErrorClass,
        error: &Report<C>,
    ) {
        match policies.general {
            GeneralErrorPolicy::Ignore => {
                for ack in acks {
                    ack.acknowledge();
                }
            }
            GeneralErrorPolicy::Log => {
                let report = self.report_general_error(domain, node, class, error);
                for ack in acks {
                    ack.reject(report.clone());
                }
            }
        }
    }

    /// Reports a general error of `node` under the `LOG` policy, as a runtime event carrying its
    /// class and node and as a log entry, and returns the report every negative acknowledgement
    /// of the failed work carries.
    fn report_general_error<C: error_stack::Context>(
        &self,
        domain: &DomainName,
        node: &NodeRef,
        class: MessageErrorClass,
        error: &Report<C>,
    ) -> String {
        let reason = format!("{error:#}");
        let report = format!(
            "{} '{}' general error in domain '{}': {}",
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
            "runtime node handled general error"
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
        _policies: &ErrorPolicies,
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

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies typed error conversion and the planned route iterator"
        )
    )]
    pub(in crate::runtime) async fn handle_planned_message_errors(
        &self,
        routing: Option<&DomainRoutingSnapshot>,
        domain: &DomainName,
        node_kind: ModelKind,
        node: impl Into<ModelName>,
        policies: &ErrorPolicies,
        errors: Vec<PlannedMessageError>,
    ) {
        let node = node.into();
        for error in errors {
            self.handle_structured_message_error(MessageErrorHandling {
                routing,
                domain,
                node_kind,
                node: &node,
                source_route: None,
                policy: &policies.message,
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

    pub(in crate::runtime) async fn handle_planned_message_errors_with_policy(
        &self,
        routing: Option<&DomainRoutingSnapshot>,
        domain: &DomainName,
        node: NodeRef,
        source_route: Option<&RelayName>,
        policy: &MessageErrorPolicy,
        errors: Vec<PlannedMessageError>,
    ) {
        for error in errors {
            self.handle_structured_message_error(MessageErrorHandling {
                routing,
                domain,
                node_kind: node.kind,
                node: &node.identifier,
                source_route,
                policy,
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

    pub(in crate::runtime) async fn dispatch_message_error_to_dlq(
        &self,
        context: MessageErrorContext<'_>,
        relay: &RelayName,
    ) -> error_stack::Result<(), MessageErrorHandlingError> {
        let MessageErrorContext {
            routing,
            domain,
            node_kind,
            node,
            source_route,
            message,
            error,
            partial_output,
            materialized_state,
            ingest_metadata,
            execution_now,
        } = context;
        let route_key = MessageErrorRouteKey {
            domain: domain.clone(),
            node: NodeRef::new(node_kind, node.clone()),
            source_route: source_route.cloned(),
            error_relay: relay.clone(),
        };
        let routing = routing.ok_or_else(|| {
            Report::new(MessageErrorHandlingError::DomainNotInstantiated {
                domain: domain.clone(),
            })
        })?;
        let route_plan = routing.message_error_plans.get(&route_key).ok_or_else(|| {
            Report::new(MessageErrorHandlingError::PreparedRouteUnavailable {
                route: route_key.clone(),
            })
        })?;
        let dlq_record = Self::execute_message_error_set_program(
            ProgramRun {
                executor: self.executor(),
                now: execution_now,
                ack_timing: &route_plan.target.services.remote_ack_timing,
            },
            &route_plan.program,
            message,
            error,
            partial_output,
            materialized_state,
            ingest_metadata,
        )
        .await?;
        let key = preserved_message_error_branch(
            &route_plan.parametrization,
            &message.key,
            relay,
            error.reference,
        )?;
        let batch =
            RelayRecordBatch::single(route_plan.schema.clone(), key, dlq_record, AckSet::empty())
                .map_err(|reason| {
                error_stack::Report::new(MessageErrorHandlingError::BatchConstruction {
                    domain: domain.clone(),
                    node: route_key.node.clone(),
                    relay: relay.clone(),
                    reason: format!("{reason:#}"),
                })
            })?;
        if route_plan.flush_policy.is_some() {
            self.enqueue_message_error_delivery(
                route_plan,
                MessageErrorDelivery {
                    batch,
                    source_acks: vec![message.acks.clone()],
                },
            )
            .await?;
        } else {
            self.ingest_stream_boundary_message(domain, relay, &route_plan.target.services, &batch)
                .await
                .map_err(|_| {
                    error_stack::Report::new(MessageErrorHandlingError::RelayRejected {
                        domain: domain.clone(),
                        node: route_key.node,
                        relay: relay.clone(),
                    })
                })?;
            message.acks.ack_success();
        }
        Ok(())
    }

    pub(in crate::runtime) async fn execute_message_error_set_program(
        run: ProgramRun<'_>,
        program: &CompiledProgramWithMaterializedInterest,
        message: &RelayMessage,
        error: &StructuredMessageError,
        partial_output: Option<&RuntimeRecordBatch>,
        materialized_state: &HashMap<String, RuntimeValue>,
        ingest_metadata: Option<&IngestFilterMapMetadata>,
    ) -> error_stack::Result<RuntimeRow, MessageErrorHandlingError> {
        let carrier = message.record.one_row_batch();
        let keys = vec![message.key.clone()];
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
        let lookup_columns = run
            .ack_timing
            .keep_alive_while_pending(
                &message.acks,
                compute_lookup_hash_map_columns(
                    run.executor,
                    program,
                    &FilterMapBatchInputs {
                        carrier: &carrier,
                        namespace_batches: &namespace_batches,
                        keys: &keys,
                        side_inputs: &side_inputs,
                        ingest_metadata,
                    },
                    run.now,
                    None,
                ),
            )
            .await
            .map_err(|lookup_error| {
                MessageErrorHandlingError::record_construction(
                    error,
                    MessageErrorRecordConstructionError::LookupColumns {
                        error: lookup_error,
                    },
                )
            })?;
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
                carrier: &carrier,
                namespace_batches: &namespace_batches,
                strict_namespaces: &["partial_output"],
                keys: &keys,
                side_inputs: &side_inputs,
                ingest_metadata,
                lookup_columns: &lookup_columns,
                uninitialized: Some(&uninitialized),
            },
            None,
        )
        .map_err(|projection_error| {
            MessageErrorHandlingError::record_construction(
                error,
                MessageErrorRecordConstructionError::InputProjection {
                    error: projection_error,
                },
            )
        })?;
        let result = run
            .ack_timing
            .keep_alive_while_pending(
                &message.acks,
                execute_program_with_selection_in_context(
                    run.executor,
                    &program.compiled,
                    &batch,
                    &VmExecutionContext {
                        now: run.now,
                        injector: Some(IngestHeaderFunctionInjector::from_metadata(
                            ingest_metadata,
                            batch.row_count(),
                        )),
                    },
                ),
            )
            .await
            .map_err(|report| {
                MessageErrorHandlingError::record_construction(
                    error,
                    MessageErrorRecordConstructionError::Execution { report },
                )
            })?;
        if result.batch.row_count() != 1 {
            return Err(MessageErrorHandlingError::record_construction(
                error,
                MessageErrorRecordConstructionError::RowCount {
                    rows: result.batch.row_count(),
                },
            ));
        }
        if let Some(side_error) = result.batch.errors().row(0).first() {
            return Err(MessageErrorHandlingError::record_construction(
                error,
                MessageErrorRecordConstructionError::SideError {
                    code: side_error.code(),
                    span: side_error.span,
                },
            ));
        }
        let output = vm_typed_batch_selected_rows_to_runtime_batch(&result.batch, &[0]).map_err(
            |projection_error| {
                MessageErrorHandlingError::record_construction(
                    error,
                    MessageErrorRecordConstructionError::OutputProjection {
                        error: projection_error,
                    },
                )
            },
        )?;
        RuntimeRow::new(Arc::new(output), 0, message.record.metadata().clone()).map_err(
            |output_error| {
                MessageErrorHandlingError::record_construction(
                    error,
                    MessageErrorRecordConstructionError::OutputRow {
                        error: output_error,
                    },
                )
            },
        )
    }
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
    use nervix_primitives::time::timeout;
    use sorted_vec::SortedSet;

    use super::*;
    use crate::{
        runtime::events::RuntimeErrorEvent,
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
        let report = MessageErrorHandlingError::record_construction(
            &error,
            MessageErrorRecordConstructionError::InputProjection { error: source },
        );
        assert_eq!(
            format!("{report:#}"),
            format!(
                "failed to construct message-error record {} for set: failed to project the \
                 message-error VM input: failed to build a VM input batch: Arrow batch has 1 \
                 columns for 2 schema fields",
                error.reference
            )
        );
    }

    /// A node's policy is handed the failure's report and renders its whole chain once: the event
    /// and every negative acknowledgement carry it after the node's kind, name and domain, and a
    /// general error the policy ignores is acknowledged without an event.
    #[nervix_primitives::test]
    async fn node_error_policies_render_the_report_they_are_given_once() {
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

        let (ignored_acks, ignored_completion) = AckSet::root();
        runtime.handle_general_error_for_acks(
            &domain,
            &NodeRef::new(ModelKind::Ingestor, named::<ModelName>("intake")),
            &ErrorPolicies {
                message: MessageErrorPolicy::Log,
                general: GeneralErrorPolicy::Ignore,
            },
            [&ignored_acks],
            MessageErrorClass::INTERNAL,
            &failure(),
        );
        assert_eq!(ignored_completion.wait().await, AckOutcome::Ack);

        let (internal_acks, internal_completion) = AckSet::root();
        runtime.handle_internal_processor_error_for_acks(
            &domain,
            ModelKind::Junction,
            named::<ModelName>("route_totals"),
            &ErrorPolicies::handled_by_log(),
            [&internal_acks],
            &failure(),
        );
        let internal_report =
            format!("junction 'route_totals' internal error in domain 'orders': {chain}");
        // Events arrive in the order they were reported, so the ignored error reported none.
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

        let (logged_acks, logged_completion) = AckSet::root();
        runtime.handle_general_error_for_acks(
            &domain,
            &NodeRef::new(ModelKind::Ingestor, named::<ModelName>("intake")),
            &ErrorPolicies::handled_by_log(),
            [&logged_acks],
            MessageErrorClass::CODEC,
            &failure(),
        );
        let logged_report = format!("ingestor 'intake' general error in domain 'orders': {chain}");
        let RuntimeEvent::Error(event) = events
            .recv()
            .await
            .expect("a logged general error is reported to the node's observers");
        assert_eq!(
            event,
            RuntimeErrorEvent {
                message: logged_report.clone(),
                error: Some(ReportedError {
                    class: MessageErrorClass::CODEC,
                    node: NodeRef::new(ModelKind::Ingestor, named::<ModelName>("intake")),
                }),
            }
        );
        assert_eq!(
            logged_completion.wait().await,
            AckOutcome::NoAck(logged_report)
        );
    }

    /// Staged rows an emitter gave up hold no row a message error could name, so the
    /// acknowledgements its connector retained follow the node's general error policy: acknowledged
    /// when it ignores general errors, and rejected with the reported failure, which an event
    /// announces with its class and node, when it logs them.
    #[nervix_primitives::test]
    async fn staged_rows_given_up_follow_the_general_error_policy() {
        use meticulous::ResultExt as _;

        let runtime = Runtime::default();
        let mut events = runtime.subscribe_events();
        let domain = domain("orders");
        let node = NodeRef::new(ModelKind::Emitter, named::<ModelName>("lake"));
        let failure = || {
            Report::new(super::super::emitter_task::EmitterRuntimeError::CommitGivenUp)
                .attach_printable("gave up after 0s of retries: the catalog refused the connection")
        };

        let (ignored, ignored_completion) = AckSet::root();
        runtime.handle_general_error_for_staged_acks(
            &domain,
            &node,
            &ErrorPolicies {
                message: MessageErrorPolicy::Log,
                general: GeneralErrorPolicy::Ignore,
            },
            &[nervix_connector::EmitterRecordAcknowledgements::new(
                ignored,
            )],
            MessageErrorClass::UNAVAILABLE,
            &failure(),
        );
        assert_eq!(ignored_completion.wait().await, AckOutcome::Ack);

        let (logged, logged_completion) = AckSet::root();
        runtime.handle_general_error_for_staged_acks(
            &domain,
            &node,
            &ErrorPolicies::handled_by_log(),
            &[nervix_connector::EmitterRecordAcknowledgements::new(logged)],
            MessageErrorClass::UNAVAILABLE,
            &failure(),
        );
        let RuntimeEvent::Error(event) = events
            .recv()
            .await
            .assured("a logged general error is reported to the node's observers");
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
                .starts_with("emitter 'lake' general error in domain 'orders': "),
            "{}",
            event.message
        );
        assert_eq!(
            logged_completion.wait().await,
            AckOutcome::NoAck(event.message)
        );
    }

    fn lowered_set(source: &str) -> nervix_vm::program::SpannedNode<nervix_vm::program::Program> {
        lower_route_construction(
            &construction(source),
            SemanticScopePolicy::read_write("error_output", "error_output"),
        )
        .expect("the test error SET lowers")
    }

    #[nervix_primitives::test]
    async fn runtime_report_chain_dlq_event_and_negative_acknowledgement() {
        use meticulous::ResultExt as _;

        let runtime = Runtime::default();
        let mut events = runtime.subscribe_events();
        let domain = domain("orders");
        let node = named::<ModelName>("calculate");
        let relay = named::<RelayName>("calculation_errors");
        let key = MessageErrorRouteKey {
            domain: domain.clone(),
            node: NodeRef::new(ModelKind::Junction, node.clone()),
            source_route: None,
            error_relay: relay.clone(),
        };
        let schema = test_schema(&[("result", ParseAsType::I64)]);
        let input_schema = test_schema(&[("amount", ParseAsType::I64)]);
        let relay_services = HashMap::from_iter([(
            relay.clone(),
            Arc::new(RelayBoundaryServices::new(
                RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
                0,
                0,
                Vec::new(),
                None,
                RelayBranchPresences::single(Arc::new(BranchPresence::new())),
                nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
            )),
        )]);
        let plans = BoundMessageErrorRoutes::bind(
            MessageErrorRouteSpecs {
                routes: vec![MessageErrorRouteSpec {
                    key,
                    program: lowered_set("SET result = input.amount"),
                    output_schema: schema,
                    target_parametrization: ResolvedParametrization::unparametrized(),
                    compile_schemas: MessageErrorCompileSchemas {
                        input: Some(input_schema),
                        ..Default::default()
                    },
                    flush_policy: None,
                }],
            },
            MessageErrorRouteBindingContext {
                immediate_minimum: nervix_models::DataPlaneSettings::default()
                    .immediate_flush_minimum(),
                vm_settings: nervix_vm::VmSettings::default(),
                relay_services: &relay_services,
                materialized_stream_specs: &HashMap::default(),
                lookups: &HashMap::default(),
                udfs: &UdfExecutor::default(),
            },
        )
        .assured("the error route projects the declared I64 field");
        let routing = DomainRoutingSnapshot {
            message_error_plans: Arc::new(plans),
            ..Default::default()
        };
        let (acks, completion) = AckSet::root();
        let error = raised_message_error(
            Timestamp::from_unix_nanos(1),
            MessageErrorClass::EVALUATION,
            "sensitive original payload".into(),
            MessageErrorOperation::Set,
            None,
            [],
        );
        let reference = error.reference;
        runtime
            .handle_structured_message_error(MessageErrorHandling {
                routing: Some(&routing),
                domain: &domain,
                node_kind: ModelKind::Junction,
                node: &node,
                source_route: None,
                policy: &MessageErrorPolicy::Dlq {
                    relay: relay.clone(),
                    assignments: Vec::new(),
                },
                message: RelayMessage {
                    key: None,
                    record: test_runtime_row([(
                        "amount".into(),
                        RuntimeValue::String("sensitive input".into()),
                    )]),
                    acks,
                },
                error,
                partial_output: None,
                materialized_state: HashMap::default(),
                ingest_metadata: None,
                execution_now: Timestamp::from_unix_nanos(1),
            })
            .await;

        let cause = format!(
            "failed to construct message-error record {reference} for set: failed to project the \
             message-error VM input: VM input field 'input.amount' expected Arrow type Int64, \
             found Utf8"
        );
        let RuntimeEvent::Error(event) = timeout(Duration::from_secs(1), events.recv())
            .await
            .assured("the DLQ failure is queued before its observation deadline")
            .assured("a failed DLQ dispatch publishes its report");
        assert_eq!(
            event,
            RuntimeErrorEvent {
                message: format!(
                    "junction 'calculate' failed to dispatch message error {reference} to DLQ \
                     'calculation_errors' in domain 'orders': {cause}"
                ),
                error: Some(ReportedError {
                    class: MessageErrorClass::EVALUATION,
                    node: NodeRef::new(ModelKind::Junction, node.clone()),
                }),
            }
        );
        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck(format!(
                "junction 'calculate' failed to dispatch message error {reference} to DLQ \
                 'calculation_errors': {cause}"
            ))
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

    #[nervix_primitives::test]
    async fn dlq_dispatch_requires_the_installed_route_plan() {
        let runtime = Runtime::new();
        let domain = domain("default");
        let node = named::<ModelName>("calculate");
        let output = named::<RelayName>("results");
        let error_relay = named::<RelayName>("route_errors");
        let message = RelayMessage {
            key: None,
            record: test_runtime_row([]),
            acks: AckSet::empty(),
        };
        let error = raised_message_error(
            Timestamp::now(),
            MessageErrorClass::EVALUATION,
            "non-sensitive evaluation failure".to_string(),
            MessageErrorOperation::Set,
            None,
            [],
        )
        .attributed_to(NodeRef::new(ModelKind::Junction, node.clone()));
        let materialized_state = HashMap::default();
        let routing = DomainRoutingSnapshot::default();
        let context = |routing| MessageErrorContext {
            routing,
            domain: &domain,
            node_kind: ModelKind::Junction,
            node: &node,
            source_route: Some(&output),
            message: &message,
            error: &error,
            partial_output: None,
            materialized_state: &materialized_state,
            ingest_metadata: None,
            execution_now: Timestamp::now(),
        };

        let failure = runtime
            .dispatch_message_error_to_dlq(context(None), &error_relay)
            .await
            .expect_err("a missing domain execution must fail");
        assert!(matches!(
            failure.current_context(),
            MessageErrorHandlingError::DomainNotInstantiated { .. }
        ));

        let failure = runtime
            .dispatch_message_error_to_dlq(context(Some(&routing)), &error_relay)
            .await
            .expect_err("the route has not been installed");
        assert!(matches!(
            failure.current_context(),
            MessageErrorHandlingError::PreparedRouteUnavailable { .. }
        ));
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
            },
            RuntimeVmCompileContext {
                settings: offloaded_vm_settings(),
                available_materialized_streams: &materialized_specs,
                available_lookups: &HashMap::default(),
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        )
        .expect("message-error SET should compile through the VM");
        let executor = single_worker_executor();
        let output = accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuClass::Data,
            Runtime::execute_message_error_set_program(
                ProgramRun {
                    executor: &executor,
                    now: occurred_at,
                    ack_timing: &SharedRemoteAckTiming::default(),
                },
                &program,
                &message,
                &error,
                Some(&partial_output),
                &materialized_state,
                None,
            ),
        )
        .await
        .expect("message-error SET should execute through the VM");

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
            },
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &HashMap::default(),
                available_lookups: &HashMap::default(),
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        )
        .expect("message-error SET should compile");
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
        };
        let message = RelayMessage {
            key: None,
            record: test_runtime_row([]),
            acks: AckSet::empty(),
        };

        let failure = Runtime::execute_message_error_set_program(
            ProgramRun {
                executor: &Executor::default(),
                now: Timestamp::now(),
                ack_timing: &SharedRemoteAckTiming::default(),
            },
            &program,
            &message,
            &original_error,
            None,
            &HashMap::default(),
            None,
        )
        .await
        .expect_err("a failing error-route SET must stop record construction");

        let MessageErrorHandlingError::RecordConstruction {
            reference: failed_reference,
            class,
            operation,
            fields: failed_fields,
            source:
                MessageErrorRecordConstructionError::SideError {
                    code: side_code, ..
                },
        } = failure.current_context()
        else {
            panic!("record construction must have its own typed failure: {failure}");
        };
        assert_eq!(*failed_reference, reference);
        assert_eq!(*class, MessageErrorClass::REFUSED);
        assert_eq!(*operation, MessageErrorOperation::Publish);
        assert_eq!(failed_fields, &fields);
        assert_eq!(*side_code, nervix_vm::ErrorCode::DivisionByZero);
        assert!(!failure.to_string().contains("sensitive-payload-value"));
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
