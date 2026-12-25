//! The WASM envelopes that the runtime's unit tests hand a guest and get back from one.
//!
//! Layer: test harness.
//!
//! - **Owns.** Input envelopes built from rows, the output envelopes and Arrow streams a guest would
//!   return, and the check of such outputs against the routes of a test.
//! - **Depends on.** The production builder of input envelopes and the production output validator.
//! - **Must not know.** Which test uses an envelope, or how a guest runs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_array::{ArrayRef, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::Schema as ArrowSchema;
use nervix_primitives::sync::StdArc;
use nervix_wasm::{
    WasmAckSidecar, WasmEnvelope, WasmOutputColumnRef, WasmOutputRow, WasmRoutedOutput,
};

use super::*;
use crate::runtime::{
    wasm_output::{WasmMaterializedOutput, WasmOutputError, WasmOutputValidator},
    wasm_processor::wasm_envelope_from_relay_batch,
};

pub(in crate::runtime) async fn wasm_input_for_records(
    schema: &Arc<super::CompiledSchema>,
    records: Vec<RuntimeRow>,
) -> (WasmEnvelope, super::WasmAckMap) {
    let messages = records
        .into_iter()
        .map(|record| super::RelayMessage {
            key: string_branch_key("tenant", "test"),
            record,
            acks: AckSet::empty(),
        })
        .collect();
    let batch = super::RelayRecordBatch::from_messages(Arc::clone(schema), messages)
        .expect("test relay batch must build");
    let mut next_token = 1;
    wasm_envelope_from_relay_batch(
        &Executor::default(),
        &SharedRemoteAckTiming::default(),
        &batch,
        &mut next_token,
    )
    .await
    .expect("WASM input envelope must build")
}

pub(in crate::runtime) async fn wasm_input_for_values(
    schema: &Arc<super::CompiledSchema>,
    values: &[i32],
) -> (WasmEnvelope, super::WasmAckMap) {
    let records = values
        .iter()
        .map(|value| test_runtime_row([("value".to_string(), RuntimeValue::I32(*value))]))
        .collect();
    wasm_input_for_records(schema, records).await
}

pub(in crate::runtime) fn wasm_input_acks(envelope: &WasmEnvelope) -> &WasmAckSidecar {
    envelope
        .input_acks()
        .expect("test envelope must be a WASM input")
}

pub(in crate::runtime) fn validate_wasm_test_outputs(
    input_schema: &Arc<super::CompiledSchema>,
    output_schema: &Arc<super::CompiledSchema>,
    ack_map: &super::WasmAckMap,
    outputs: Vec<WasmEnvelope>,
) -> error_stack::Result<Vec<WasmMaterializedOutput>, WasmOutputError> {
    validate_wasm_test_output_groups(
        input_schema,
        vec![("output", Arc::clone(output_schema))],
        ack_map,
        outputs,
    )
}

pub(in crate::runtime) fn validate_wasm_test_output_groups(
    input_schema: &Arc<super::CompiledSchema>,
    schemas: Vec<(&str, Arc<super::CompiledSchema>)>,
    ack_map: &super::WasmAckMap,
    outputs: Vec<WasmEnvelope>,
) -> error_stack::Result<Vec<WasmMaterializedOutput>, WasmOutputError> {
    let output_schemas = schemas
        .into_iter()
        .map(|(relay, schema)| (named::<RelayName>(relay), schema))
        .collect::<Vec<_>>();
    let output_routes = super::RelayProcessorOutputsNode {
        routes: output_schemas
            .iter()
            .map(|(relay, _)| super::RelayProcessorOutputNode {
                relay: relay.clone(),
                construction: nervix_models::RouteConstruction::default(),
                flush_policy: None,
                pending: Vec::new(),
                flush_timer: BranchBufferTimer::default(),
                compiled_program: None,
                held: super::held_batches::HeldBatchLine::detached(
                    nervix_models::HeldMemoryHolder::Buffers,
                )
                .buffer(),
            })
            .collect(),
    };
    WasmOutputValidator {
        ack_map,
        input_schema,
        output_schemas: &output_schemas,
        output_routes: &output_routes,
    }
    .validate(outputs)
}

pub(in crate::runtime) fn wasm_test_output(
    columns: Vec<WasmOutputColumnRef>,
    rows: Vec<WasmOutputRow>,
) -> WasmEnvelope {
    WasmEnvelope::output(
        Vec::new(),
        vec![WasmRoutedOutput::new(
            "output",
            columns,
            WasmAckSidecar {
                rows,
                acked: Vec::new(),
                nacked: Vec::new(),
                message_errors: Vec::new(),
            },
        )],
    )
}

pub(in crate::runtime) fn wasm_test_generated_output(
    generated_arrow_ipc_batch: Vec<u8>,
    columns: Vec<WasmOutputColumnRef>,
    rows: Vec<WasmOutputRow>,
) -> WasmEnvelope {
    WasmEnvelope::output(
        generated_arrow_ipc_batch,
        vec![WasmRoutedOutput::new(
            "output",
            columns,
            WasmAckSidecar {
                rows,
                acked: Vec::new(),
                nacked: Vec::new(),
                message_errors: Vec::new(),
            },
        )],
    )
}

pub(in crate::runtime) fn wasm_guest_column(
    field: arrow_schema::Field,
    array: ArrayRef,
) -> Vec<u8> {
    let schema = StdArc::new(ArrowSchema::new(vec![field.with_name("")]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![array]).expect("guest column batch must build");
    wasm_guest_stream(schema, &[batch])
}

pub(in crate::runtime) fn wasm_generated_pool(
    fields: Vec<arrow_schema::Field>,
    arrays: Vec<ArrayRef>,
) -> Vec<u8> {
    let schema = StdArc::new(ArrowSchema::new(
        fields
            .into_iter()
            .map(|field| field.with_name(""))
            .collect::<Vec<_>>(),
    ));
    let batch =
        RecordBatch::try_new(schema.clone(), arrays).expect("generated pool batch must build");
    wasm_guest_stream(schema, &[batch])
}

pub(in crate::runtime) fn wasm_guest_stream(
    schema: StdArc<ArrowSchema>,
    batches: &[RecordBatch],
) -> Vec<u8> {
    let mut ipc = Vec::new();
    {
        let mut writer =
            StreamWriter::try_new(&mut ipc, &schema).expect("guest column writer must build");
        for batch in batches {
            writer.write(batch).expect("guest column must encode");
        }
        writer.finish().expect("guest column stream must finish");
    }
    ipc
}
