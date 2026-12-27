//! Building a window route's result and handling failures before dispatch.
//!
//! Layer: data plane.
//! - **Owns.** Turning one calculation into a relay record or offering its error to that route.
//! - **Depends on.** Retained window rows, bound output routes and message error handling.
//! - **Must not know.** How the window admits or evicts its rows, or how its routes were declared.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "builds the data plane window output declared above"
    )
)]

use error_stack::{Report, ResultExt as _};

use super::{WindowProcessorError, WindowProcessorState, evaluate_window_aggregate};
use crate::runtime::{
    message_error::{finalized_partial_output, partial_output_batch},
    message_error_program::{MessageErrorProgramInput, MessageErrorRemains},
    *,
};

/// Values ready before the result failed. This report attachment is read only by the error arm.
struct WindowPartialOutput(RuntimeRecordBatch);

pub(super) async fn build_window_output(
    dispatch: &ProcessorOutputDispatchContext<'_>,
    state: &WindowProcessorState,
    relay: &RelayName,
    program: &CompiledWindowAggregateProgram,
    metadata: &RuntimeRecordMetadata,
    roots: &NewRowRoots,
) -> error_stack::Result<RelayRecordBatch, WindowProcessorError> {
    let schema = dispatch
        .branch
        .relay_schema(relay)
        .change_context_lazy(|| WindowProcessorError::OutputSchema {
            relay: relay.clone(),
        })?;
    let output = Arc::new(
        evaluate_window_aggregate(
            dispatch.branch.runtime.executor(),
            program,
            state,
            &schema,
            dispatch.execution_now,
        )
        .await
        .change_context_lazy(|| WindowProcessorError::RouteAggregate {
            relay: relay.clone(),
        })?,
    );
    let record = RuntimeRow::new(output.clone(), 0, metadata.clone()).map_err(|error| {
        window_output_with_partial(
            error.change_context(WindowProcessorError::OutputRow {
                relay: relay.clone(),
            }),
            finalized_partial_output(&output, 0),
        )
    })?;
    // A result is a new row: it starts its own acknowledgement root and carries no share of the
    // rows it was computed from, which the window answered as it took them in.
    // Retained input rows can still carry the branch's former inherited partition. A newly
    // emitted result belongs to the branch's current partition after the topology changes.
    RelayRecordBatch::single(schema, dispatch.branch.key.clone(), record, roots.start()).map_err(
        |error| {
            window_output_with_partial(
                error.change_context(WindowProcessorError::OutputBatch {
                    relay: relay.clone(),
                }),
                finalized_partial_output(&output, 0),
            )
        },
    )
}

pub(super) fn window_output_with_partial(
    failure: Report<WindowProcessorError>,
    partial_output: Option<RuntimeRecordBatch>,
) -> Report<WindowProcessorError> {
    match partial_output {
        Some(output) => failure.attach(WindowPartialOutput(output)),
        None => failure,
    }
}

pub(super) async fn report_failed_window_output(
    dispatch: &ProcessorOutputDispatchContext<'_>,
    metadata: &RuntimeRecordMetadata,
    output_index: usize,
    failure: &Report<WindowProcessorError>,
) {
    let evaluation_failure = failure
        .frames()
        .filter_map(|frame| frame.downcast_ref::<WindowProcessorError>())
        .find(|cause| {
            matches!(
                cause,
                WindowProcessorError::SumOverflow { .. }
                    | WindowProcessorError::StatisticNotFinite { .. }
                    | WindowProcessorError::StatisticOverflow { .. }
                    | WindowProcessorError::SketchEstimateOverflow
                    | WindowProcessorError::AggregateExprExecution
                    | WindowProcessorError::AggregateExprRow { .. }
                    | WindowProcessorError::AggregateExprNullOutput { .. }
            )
        });
    let class = if evaluation_failure.is_some() {
        MessageErrorClass::EVALUATION
    } else {
        MessageErrorClass::INTERNAL
    };
    let fields = evaluation_failure.and_then(|cause| match cause {
        WindowProcessorError::AggregateExprRow { field, .. }
        | WindowProcessorError::AggregateExprNullOutput { field } => {
            Some(FieldPath::new(format!("output.{field}")))
        }
        _ => None,
    });
    let error = raised_message_error(
        dispatch.execution_now,
        class,
        format!("{failure:#}"),
        MessageErrorOperation::Window,
        None,
        fields,
    );
    let branch = &dispatch.branch;
    let key = &branch.key;
    let routing = branch.routing_snapshot.as_deref();
    let materialized_state = match routing {
        Some(routing) => match dispatch
            .materialized_state
            .resolve(routing, dispatch, key)
            .await
        {
            Ok(values) => relay_state_snapshot_from_side_inputs(&values),
            Err(error) => {
                debug!(
                    error = %format_args!("{error:#}"),
                    "failed to capture relay state for a window result error"
                );
                HashMap::default()
            }
        },
        None => HashMap::default(),
    };
    branch
        .runtime
        .handle_result_message_error(
            MessageErrorSourceContext {
                routing,
                domain: &branch.domain,
                node_kind: dispatch.node_kind,
                node: dispatch.processor,
                execution_now: dispatch.execution_now,
            },
            output_index,
            MessageErrorProgramInput {
                record: None,
                key,
                metadata,
                acks: &AckSet::empty(),
            },
            error,
            MessageErrorRemains {
                partial_output: failure
                    .downcast_ref::<WindowPartialOutput>()
                    .map(|output| &output.0),
                materialized_state: &materialized_state,
                ingest_metadata: None,
                payload: None,
            },
        )
        .await;
}

pub(super) fn capture_partial_window_columns(
    fields: &arrow_schema::Fields,
    columns: Vec<ArrayRef>,
) -> Option<RuntimeRecordBatch> {
    if columns.is_empty() {
        return None;
    }
    let fields = fields
        .iter()
        .take(columns.len())
        .map(|field| StdArc::new(field.as_ref().clone().with_nullable(true)))
        .collect();
    match partial_output_batch(fields, columns) {
        Ok(batch) => Some(batch),
        Err(error) => {
            debug!(error = %format_args!("{error:#}"), "failed to capture partial window output");
            None
        }
    }
}
