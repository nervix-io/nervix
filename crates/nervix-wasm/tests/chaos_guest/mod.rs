//! What the checked-in guests of the external chaos runner share, for the tests that generate them.
//!
//! Every guest reads the stateful record of the chaos graphs and writes, for each row it lets go,
//! one output envelope that references all input columns and adds the number of rows its branch has
//! let go so far. The envelope is encoded once by the current guest ABI and copied into the
//! module's data segment, where the guest patches the row's token and count. This module owns that
//! envelope, the guest memory it lives in, the module text that reads an input envelope, and the
//! host and batches the tests drive a checked-in module with.

use std::{iter, path::PathBuf, time::Duration};

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{FieldName, ParseAsType, SchemaField, Timestamp, WasmProcessorLimits};
use nervix_primitives::sync::StdArc;
use nervix_wasm::{
    BranchWasmGuest, CompiledWasmProcessor, WasmAckSidecar, WasmAckToken, WasmBranchInit,
    WasmEnvelope, WasmExecutionContext, WasmGuestError, WasmOutputColumnRef, WasmOutputRow,
    WasmProcessorField, WasmProcessorSchema, WasmProcessorType, WasmRoutedOutput, WasmRuntime,
    WasmRuntimeConfig,
};
use nonzero_ext::nonzero;

/// The relay the chaos graph routes the guest's output to.
pub const OUTPUT_RELAY: &str = "chaos_counted";
/// The input fields of the chaos graph's stateful record, in declared order.
const INPUT_FIELDS: [(&str, WasmProcessorType); 6] = [
    ("event_id", WasmProcessorType::String),
    ("branch_name", WasmProcessorType::String),
    ("sequence", WasmProcessorType::I64),
    ("branch_index", WasmProcessorType::I64),
    ("dedup_key", WasmProcessorType::String),
    ("content", WasmProcessorType::String),
];
/// The output field the guest generates after every input field.
pub const COUNT_FIELD: &str = "branch_count";
/// Placeholder values the generator encodes into the output envelope and the guest overwrites
/// for every row it emits: the input row's acknowledgement token, which appears both as the row's
/// carried token and as its source token, and the generated count.
const TOKEN_PLACEHOLDER: u64 = 0x4a3b_2c1d_6e5f_8071;
const COUNT_PLACEHOLDER: i64 = 0x5c6d_7e8f_1a2b_3c4d;

/// Guest memory layout. The output envelope is copied once into its data segment; the saved
/// count, the acknowledgement tokens the guest keeps, and the host's input buffer each own a
/// disjoint range below and above the first page boundary.
pub const ENVELOPE_ADDRESS: usize = 1024;
#[allow(dead_code)]
pub const STATE_TABLES_ADDRESS: usize = 2048;
#[allow(dead_code)]
pub const SCAN_REPLY_ADDRESS: usize = 2560;
#[allow(dead_code)]
pub const DELETE_REPLY_ADDRESS: usize = 3584;
#[allow(dead_code)]
pub const REFUSE_UPDATE_REPLY_ADDRESS: usize = 3712;
#[allow(dead_code)]
pub const RESET_MARKER_ADDRESS: usize = 3968;
#[allow(dead_code)]
pub const RESET_MARKER: &str = "__guest_reset__";
pub const STATE_ADDRESS: usize = 4096;
pub const TOKENS_ADDRESS: usize = 8192;
const INPUT_ADDRESS: usize = 65536;
/// The most tokens the guest's token range holds.
pub const MAX_TOKENS: usize = (INPUT_ADDRESS - TOKENS_ADDRESS) / 8;
pub const SAVED_STATE_BYTES: usize = 8;

/// The path of the checked-in module `file`.
pub fn module_path(file: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/chaos/fixtures/wasm/processors")
        .join(file)
}

/// The text of the checked-in module `file`.
pub fn checked_in_module(file: &str) -> String {
    std::fs::read_to_string(module_path(file))
        .assured("the chaos fixture directory holds every checked-in guest")
}

/// Writes `text` over the checked-in module `file`.
pub fn write_module(file: &str, text: &str) {
    std::fs::write(module_path(file), text)
        .assured("the chaos fixture directory is writable in a checkout");
}

fn processor_field(name: &str, ty: WasmProcessorType) -> WasmProcessorField {
    WasmProcessorField {
        name: name.to_string(),
        ty,
        optional: false,
        sensitive: false,
    }
}

fn input_schema() -> WasmProcessorSchema {
    WasmProcessorSchema {
        name: "chaos_state_record".to_string(),
        fields: INPUT_FIELDS
            .iter()
            .map(|(name, ty)| processor_field(name, ty.clone()))
            .collect(),
    }
}

fn output_schema() -> WasmProcessorSchema {
    let mut schema = input_schema();
    schema.name = "chaos_counted_record".to_string();
    schema
        .fields
        .push(processor_field(COUNT_FIELD, WasmProcessorType::I64));
    schema
}

/// The Arrow field a generated column must have to fill the count field: the destination field
/// without its name, exactly as the server compares them.
fn generated_count_field() -> Field {
    let count = SchemaField {
        name: FieldName::parse(COUNT_FIELD).assured("the count field name is a valid name"),
        ty: ParseAsType::I64,
        optional: false,
        sensitive: false,
    };
    count.arrow_field().with_name("")
}

/// One Arrow IPC stream holding one generated row with `count`.
fn generated_count_ipc(count: i64) -> Vec<u8> {
    let schema = StdArc::new(Schema::new(vec![generated_count_field()]));
    let column = StdArc::new(Int64Array::from(vec![count]));
    let batch = RecordBatch::try_new(schema.clone(), vec![column])
        .assured("one Int64 column matches its one-field schema");
    let mut ipc = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut ipc, &schema)
            .assured("an in-memory IPC writer accepts a one-field schema");
        writer
            .write(&batch)
            .assured("an in-memory IPC writer accepts a batch of its schema");
        writer
            .finish()
            .assured("an in-memory IPC writer finishes its stream");
    }
    ipc
}

/// The columns of every routed row: all input columns, then the generated count.
fn output_columns() -> Vec<WasmOutputColumnRef> {
    (0..INPUT_FIELDS.len())
        .map(|index| WasmOutputColumnRef::Input {
            column_index: u32::try_from(index).assured("the input schema has six fields"),
        })
        .chain(iter::once(WasmOutputColumnRef::Generated {
            column_index: 0,
        }))
        .collect()
}

/// The output envelope the guest emits for one input row, with the placeholders still in place.
fn encoded_output_envelope() -> Vec<u8> {
    let acks = WasmAckSidecar {
        rows: vec![WasmOutputRow {
            tokens: vec![WasmAckToken(TOKEN_PLACEHOLDER)],
            source_token: Some(WasmAckToken(TOKEN_PLACEHOLDER)),
        }],
        ..WasmAckSidecar::default()
    };
    WasmEnvelope::output(
        generated_count_ipc(COUNT_PLACEHOLDER),
        vec![WasmRoutedOutput::new(OUTPUT_RELAY, output_columns(), acks)],
    )
    .encode()
    .assured("an output envelope of one routed row encodes")
}

/// Every offset at which `needle` occurs in `bytes`.
fn offsets_of(bytes: &[u8], needle: [u8; 8]) -> Vec<usize> {
    bytes
        .windows(needle.len())
        .enumerate()
        .filter(|(_, window)| *window == needle)
        .map(|(offset, _)| offset)
        .collect()
}

/// The output envelope as a guest holds it: the text of its data segment at [`ENVELOPE_ADDRESS`]
/// and the addresses the guest writes a row's token and count to.
pub struct OutputEnvelope {
    pub text: String,
    pub len: usize,
    pub carried_token_address: usize,
    pub source_token_address: usize,
    pub count_address: usize,
}

impl OutputEnvelope {
    /// The envelope the current guest ABI encodes.
    pub fn current() -> Self {
        let envelope = encoded_output_envelope();
        assert!(
            ENVELOPE_ADDRESS + envelope.len() <= STATE_ADDRESS,
            "the output envelope must fit below the saved state"
        );
        let token_offsets = offsets_of(&envelope, TOKEN_PLACEHOLDER.to_le_bytes());
        assert_eq!(
            token_offsets.len(),
            2,
            "the token placeholder is the row's carried token and its source token"
        );
        let count_offsets = offsets_of(&envelope, COUNT_PLACEHOLDER.to_le_bytes());
        assert_eq!(
            count_offsets.len(),
            1,
            "the count placeholder is the generated row"
        );
        Self {
            text: envelope
                .iter()
                .map(|byte| format!("\\{byte:02x}"))
                .collect::<String>(),
            len: envelope.len(),
            carried_token_address: ENVELOPE_ADDRESS + token_offsets[0],
            source_token_address: ENVELOPE_ADDRESS + token_offsets[1],
            count_address: ENVELOPE_ADDRESS + count_offsets[0],
        }
    }
}

/// The state-tables declaration (`counters (branch_count I64)`), 1-row scan reply template, and
/// state-change replies for the branch-counting guest, encoded once by the current guest ABI.
#[allow(dead_code)]
pub struct StateTableFixture {
    pub declaration_text: String,
    pub declaration_len: usize,
    pub scan_reply_text: String,
    pub scan_reply_len: usize,
    pub scan_count_address: usize,
    pub delete_reply_text: String,
    pub delete_reply_len: usize,
    pub refuse_update_reply_text: String,
    pub refuse_update_reply_len: usize,
}

#[allow(dead_code)]
impl StateTableFixture {
    pub fn counters() -> Self {
        let declaration = nervix_wasm_protocol::StateTablesDeclaration {
            tables: vec![nervix_wasm_protocol::StateTableDeclaration {
                schema: nervix_wasm_protocol::ProcessorSchema {
                    name: "counters".to_owned(),
                    fields: vec![nervix_wasm_protocol::ProcessorField {
                        name: COUNT_FIELD.to_owned(),
                        ty: nervix_wasm_protocol::ProcessorType::I64,
                        optional: false,
                        sensitive: false,
                    }],
                },
                allows_delete: true,
                allows_update: false,
            }],
        }
        .encode();
        assert!(
            STATE_TABLES_ADDRESS + declaration.len() <= SCAN_REPLY_ADDRESS,
            "state-tables declaration must fit before scan reply"
        );

        let schema = StdArc::new(Schema::new(vec![Field::new(
            COUNT_FIELD,
            DataType::Int64,
            false,
        )]));
        let column = StdArc::new(Int64Array::from(vec![COUNT_PLACEHOLDER]));
        let batch = RecordBatch::try_new(schema.clone(), vec![column])
            .assured("one Int64 column matches its one-field schema");
        let mut ipc = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut ipc, &schema)
                .assured("an in-memory IPC writer accepts a one-field schema");
            writer
                .write(&batch)
                .assured("an in-memory IPC writer accepts a batch of its schema");
            writer
                .finish()
                .assured("an in-memory IPC writer finishes its stream");
        }
        let scan_reply = nervix_wasm_protocol::StateScanReply {
            arrow_ipc_batch: ipc,
            next_position: None,
        }
        .encode();
        assert!(
            SCAN_REPLY_ADDRESS + scan_reply.len() <= DELETE_REPLY_ADDRESS,
            "scan reply must fit before delete reply"
        );
        let delete_reply =
            nervix_wasm_protocol::StateChangeReply::Changed { rows_changed: 1 }.encode();
        assert!(
            DELETE_REPLY_ADDRESS + delete_reply.len() <= REFUSE_UPDATE_REPLY_ADDRESS,
            "delete reply must fit before refuse update reply"
        );
        let refuse_update_reply = nervix_wasm_protocol::StateChangeReply::Refused {
            reason: "state table 'counters' does not accept UPDATE".to_owned(),
        }
        .encode();
        assert!(
            REFUSE_UPDATE_REPLY_ADDRESS + refuse_update_reply.len() <= STATE_ADDRESS,
            "refuse update reply must fit before saved state"
        );
        let count_offsets = offsets_of(&scan_reply, COUNT_PLACEHOLDER.to_le_bytes());
        assert_eq!(
            count_offsets.len(),
            1,
            "the count placeholder appears once in the scan reply Arrow IPC batch"
        );
        Self {
            declaration_text: declaration
                .iter()
                .map(|byte| format!("\\{byte:02x}"))
                .collect(),
            declaration_len: declaration.len(),
            scan_reply_text: scan_reply
                .iter()
                .map(|byte| format!("\\{byte:02x}"))
                .collect(),
            scan_reply_len: scan_reply.len(),
            scan_count_address: SCAN_REPLY_ADDRESS + count_offsets[0],
            delete_reply_text: delete_reply
                .iter()
                .map(|byte| format!("\\{byte:02x}"))
                .collect(),
            delete_reply_len: delete_reply.len(),
            refuse_update_reply_text: refuse_update_reply
                .iter()
                .map(|byte| format!("\\{byte:02x}"))
                .collect(),
            refuse_update_reply_len: refuse_update_reply.len(),
        }
    }
}

/// The functions and exports that hand a guest its input: the FlatBuffers readers `$field`,
/// `$follow` and `$input_rows`, the buffer the host writes to, and the calls a guest answers
/// without using them. They read the global `$read_ptr`, which the guest declares.
pub fn input_functions() -> String {
    format!(
        r#"  ;; The absolute address of field `slot` of the FlatBuffers table at `table`.
  (func $field (param $table i32) (param $slot i32) (result i32)
    local.get $table
    local.get $table local.get $table i32.load i32.sub
    i32.const 4 i32.add local.get $slot i32.const 2 i32.mul i32.add
    i32.load16_u i32.add)
  ;; The absolute address an unsigned FlatBuffers offset at `address` points to.
  (func $follow (param $address i32) (result i32)
    local.get $address local.get $address i32.load i32.add)
  ;; The row vector of the input envelope's acknowledgement sidecar.
  (func $input_rows (param $ptr i32) (result i32)
    local.get $ptr i32.const 4 i32.add call $follow
    i32.const 1 call $field call $follow
    i32.const 1 call $field call $follow
    i32.const 0 call $field call $follow)
  (func (export "nervix_buffer_ptr") (result i32) global.get $read_ptr)
  (func (export "nervix_alloc") (param $len i32) (result i32)
    (local $pages i32)
    local.get $len i32.const {INPUT_ADDRESS} i32.add i32.const 65535 i32.add
    i32.const 16 i32.shr_u local.set $pages
    local.get $pages memory.size i32.gt_u
    if
      local.get $pages memory.size i32.sub memory.grow
      i32.const -1 i32.eq
      if unreachable end
    end
    i32.const {INPUT_ADDRESS})
  (func (export "nervix_init") (param i32 i32) (result i32) (i32.const 0))
  (func (export "nervix_current_domain_time_nanos") (result i64) (i64.const 0))"#
    )
}

/// The checked-in module `file`, compiled by the host.
pub async fn compiled_guest(file: &str) -> CompiledWasmProcessor {
    let runtime = WasmRuntime::new(WasmRuntimeConfig {
        engine: nervix_wasm::WasmEngineSettings::default(),
        optimize: false,
        epoch_tick_interval: Duration::from_millis(5),
        epoch_deadline_ticks: 2_000,
        max_guest_buffer_bytes: 64 * 1024 * 1024,
    })
    .assured("the host runtime starts with a valid configuration");
    runtime
        .compile_processor(
            &nervix_execution::Executor::default(),
            checked_in_module(file).as_bytes(),
        )
        .await
        .assured("every checked-in guest compiles")
}

/// Starts `branch` of `compiled` from `saved`, or without saved state.
pub async fn started_branch(
    compiled: &CompiledWasmProcessor,
    branch: &str,
    saved: Option<&[u8]>,
) -> error_stack::Result<BranchWasmGuest, WasmGuestError> {
    let limits = WasmProcessorLimits {
        max_fuel: nonzero!(1_000_000_000u64),
        max_memory_bytes: nonzero!(67_108_864u64),
        max_table_elements: 4_096,
    };
    let init = WasmBranchInit {
        domain_name: "chaos_baseline".to_string(),
        domain_type: "UNPACED".to_string(),
        branch_key: Some(format!("branch_name={branch}").into_bytes()),
        input_schema: input_schema(),
        output_schemas: vec![output_schema()],
    };
    compiled
        .instantiate_branch(
            &nervix_execution::Executor::default(),
            limits,
            init,
            context(),
            saved,
        )
        .await
}

pub fn context() -> WasmExecutionContext {
    WasmExecutionContext::new(Timestamp::from_unix_nanos(1_700_000_000_000_000_000))
}

/// An input envelope of `rows` stateful records of `branch`, each carrying the token
/// `first_token + row`.
pub fn input_envelope(
    branch: &str,
    first_index: i64,
    first_token: u64,
    rows: usize,
) -> WasmEnvelope {
    let schema = StdArc::new(Schema::new(
        INPUT_FIELDS
            .iter()
            .map(|(name, ty)| match ty {
                WasmProcessorType::I64 => Field::new(*name, DataType::Int64, false),
                _ => Field::new(*name, DataType::Utf8, false),
            })
            .collect::<Vec<_>>(),
    ));
    let indexes = (0..rows)
        .map(|row| first_index + i64::try_from(row).assured("a test batch has a few rows"))
        .collect::<Vec<_>>();
    let text = |prefix: &str| {
        let column: StdArc<dyn Array> = StdArc::new(StringArray::from(
            indexes
                .iter()
                .map(|index| format!("{prefix}-{index}"))
                .collect::<Vec<_>>(),
        ));
        column
    };
    let number = |values: Vec<i64>| {
        let column: StdArc<dyn Array> = StdArc::new(Int64Array::from(values));
        column
    };
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            text(branch),
            StdArc::new(StringArray::from(vec![branch.to_string(); rows])),
            number(indexes.iter().map(|index| index * 2).collect()),
            number(indexes.clone()),
            text("key"),
            text("content"),
        ],
    )
    .assured("six columns match the six-field input schema");
    let mut ipc = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut ipc, &schema)
            .assured("an in-memory IPC writer accepts the input schema");
        writer
            .write(&batch)
            .assured("an in-memory IPC writer accepts a batch of its schema");
        writer
            .finish()
            .assured("an in-memory IPC writer finishes its stream");
    }
    let tokens = (0..rows)
        .map(|row| first_token + u64::try_from(row).assured("a test batch has a few rows"))
        .map(|token| WasmOutputRow {
            tokens: vec![WasmAckToken(token)],
            source_token: Some(WasmAckToken(token)),
        })
        .collect();
    WasmEnvelope::input(
        ipc,
        WasmAckSidecar {
            rows: tokens,
            ..WasmAckSidecar::default()
        },
    )
}

/// The row each emitted envelope routes: its carried and source token, and its generated count.
#[derive(Debug, PartialEq, Eq)]
pub struct CountedRow {
    pub token: u64,
    pub count: i64,
}

pub fn counted_rows(outputs: &[WasmEnvelope]) -> Vec<CountedRow> {
    let mut rows = Vec::new();
    for output in outputs {
        let WasmEnvelope::Output {
            generated_arrow_ipc_batch,
            outputs,
        } = output
        else {
            panic!("the guest emits output envelopes only");
        };
        assert_eq!(outputs.len(), 1, "every envelope routes one output");
        let routed = &outputs[0];
        assert_eq!(routed.output_relay, OUTPUT_RELAY);
        assert_eq!(routed.columns, output_columns());
        assert_eq!(routed.acks.rows.len(), 1, "every envelope routes one row");
        let row = &routed.acks.rows[0];
        assert_eq!(row.tokens.len(), 1);
        assert_eq!(row.source_token, Some(row.tokens[0]));
        assert!(routed.acks.acked.is_empty() && routed.acks.nacked.is_empty());
        let reader = StreamReader::try_new(generated_arrow_ipc_batch.as_ref(), None)
            .assured("the guest emits the generator's IPC stream");
        assert_eq!(reader.schema().fields().len(), 1);
        assert_eq!(reader.schema().field(0), &generated_count_field());
        let batches = reader
            .collect::<Result<Vec<_>, _>>()
            .assured("the guest emits the generator's IPC stream");
        assert_eq!(batches.len(), 1);
        let counts = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .verified("the schema assertion above checked an Int64 column");
        assert_eq!(counts.len(), 1);
        rows.push(CountedRow {
            token: row.tokens[0].0,
            count: counts.value(0),
        });
    }
    rows
}
