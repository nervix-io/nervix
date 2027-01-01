//! Cross-language FlatBuffers protocol for the Nervix WASM ABI.
//!
//! Decoding first produces verified borrowed views. Large Arrow IPC vectors stay
//! borrowed from the FlatBuffer until a caller explicitly asks for an owned model.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The FlatBuffers schema of the ABI, its encoders, its verified decoders, the borrowed
//!   views decoding produces, and the return codes that classify a rejected saved state.
//! - **Depends on.** `flatbuffers` and `error-stack`.
//! - **Must not know.** Anything in Nervix, deliberately. Guests link this crate, so a Model or a
//!   name type named here would pull the server's vocabulary into every guest.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use error_stack::{Report, Result, ResultExt as _};
use flatbuffers::{Allocator, FlatBufferBuilder, WIPOffset};
use meticulous::{OptionExt as _, ResultExt as _};
pub use nervix_decimal::{DecimalDigits, DecimalWidth};
use thiserror::Error;

#[allow(
    clippy::extra_unused_lifetimes,
    mismatched_lifetime_syntaxes,
    unused_imports
)]
mod generated {
    include!(concat!(
        env!("OUT_DIR"),
        "/flatbuffers/nervix_wasm_generated.rs"
    ));
}

use generated::nervix_wasm as wire;

#[cfg(test)]
mod properties;

pub const FILE_IDENTIFIER: &str = wire::MESSAGE_IDENTIFIER;
pub const SERIALIZATION_NAME: &str = "FlatBuffers";

/// Maximum number of state tables one guest module version may declare.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the WASM guest state-table contract bounds how many tables a module version may \
                  declare"
    )
)]
pub const MAX_STATE_TABLES: usize = 64;

/// Maximum number of columns one guest-declared state table may carry.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the WASM guest state-table contract bounds how many columns one declared table \
                  may carry"
    )
)]
pub const MAX_STATE_TABLE_COLUMNS: usize = 256;

/// Maximum byte length of the opaque scan position a guest returns or receives.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the WASM guest state-table contract bounds the opaque scan position carried in \
                  continuation tokens"
    )
)]
pub const MAX_STATE_SCAN_POSITION_BYTES: usize = 1024;

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the WASM guest ABI reserves nervix_load_state's return code -7 for saved bytes \
                  that are not a snapshot envelope the guest can decode"
    )
)]
const SNAPSHOT_ENVELOPE_REJECTED: i32 = -7;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the WASM guest ABI reserves nervix_load_state's return code -8 for application \
                  state the guest refuses inside a decoded snapshot envelope"
    )
)]
const APPLICATION_STATE_REJECTED: i32 = -8;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the WASM guest ABI answers a nervix_request_state_reset the host takes with 0"
    )
)]
const STATE_RESET_ACCEPTED: i32 = 0;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the WASM guest ABI answers a nervix_request_state_reset the guest operation in \
                  progress cannot carry with -9"
    )
)]
const STATE_RESET_REFUSED: i32 = -9;

/// A guest's verdict that the saved state `nervix_load_state` handed it cannot be restored.
///
/// Each verdict has its own `nervix_load_state` return code, and those two codes are the only
/// restore outcome that says anything about the saved bytes. A trap, an exhausted execution limit,
/// or any other negative code while restoring is a failure of the restore itself, so the host keeps
/// the saved state exactly as it was.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SavedStateRejection {
    /// The saved bytes are not a snapshot envelope this guest can decode.
    SnapshotEnvelope,
    /// The guest decoded the snapshot envelope and refuses the application state it carries.
    ApplicationState,
}

impl SavedStateRejection {
    /// The `nervix_load_state` return code that reports this verdict.
    pub const fn code(self) -> i32 {
        match self {
            Self::SnapshotEnvelope => SNAPSHOT_ENVELOPE_REJECTED,
            Self::ApplicationState => APPLICATION_STATE_REJECTED,
        }
    }

    /// The verdict a `nervix_load_state` return code reports, or `None` for every code that is not
    /// one.
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            SNAPSHOT_ENVELOPE_REJECTED => Some(Self::SnapshotEnvelope),
            APPLICATION_STATE_REJECTED => Some(Self::ApplicationState),
            _ => None,
        }
    }
}

/// The host's answer to a guest that asked it to replace this branch's guest-state lifetime.
///
/// A guest asks with the `nervix_request_state_reset` host import and reads the answer from its
/// return code. An accepted request is scheduled for after the callback returns and is scoped to
/// the calling branch and the state generation it runs in; a guest cannot name another processor,
/// domain, branch, or generation. Acceptance says the host took the request, never that the new
/// lifetime began: the guest learns that only by being asked to initialize again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StateResetRequestAnswer {
    /// The host took the request and replaces the lifetime once the callback returns.
    Accepted,
    /// The guest operation in progress cannot carry a request, so nothing was scheduled. Only the
    /// callbacks that the host completes by saving the guest's state — processing a batch, a
    /// timeout, and a quiesce flush — have uncommitted effects a reset can discard.
    Refused,
}

impl StateResetRequestAnswer {
    /// The `nervix_request_state_reset` return code that reports this answer.
    pub const fn code(self) -> i32 {
        match self {
            Self::Accepted => STATE_RESET_ACCEPTED,
            Self::Refused => STATE_RESET_REFUSED,
        }
    }

    /// The answer a `nervix_request_state_reset` return code reports, or `None` for every code
    /// that is not one.
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            STATE_RESET_ACCEPTED => Some(Self::Accepted),
            STATE_RESET_REFUSED => Some(Self::Refused),
            _ => None,
        }
    }
}

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("WASM message does not have the {FILE_IDENTIFIER} FlatBuffers identifier")]
    InvalidIdentifier,
    #[error("WASM size-prefixed FlatBuffer declares {declared} bytes but received {actual}")]
    LengthMismatch { declared: usize, actual: usize },
    #[error("WASM FlatBuffer failed verification")]
    InvalidFlatbuffer(#[source] flatbuffers::InvalidFlatbuffer),
    #[error("expected WASM {expected} payload, found {actual}")]
    UnexpectedPayload {
        expected: &'static str,
        actual: &'static str,
    },
    #[error("WASM FlatBuffer contains unknown {kind} value {value}")]
    UnknownEnum { kind: &'static str, value: u8 },
    #[error("WASM processor type '{kind}' is missing its element type")]
    MissingElementType { kind: &'static str },
    #[error("WASM decimal type declares invalid precision {precision} and scale {scale}")]
    InvalidDecimalDigits { precision: u8, scale: u8 },
    #[error("WASM uninitialized output column must use column index 0, found {column_index}")]
    InvalidUninitializedColumnIndex { column_index: u32 },
    #[error("WASM state scan position is {size} bytes, exceeding the {limit}-byte bound")]
    StateScanPositionTooLarge { size: usize, limit: usize },
    #[error(
        "WASM state change reply cannot combine a refusal with a non-zero count or a change with \
         a refusal reason"
    )]
    InvalidStateChangeReply,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BranchInit {
    pub domain_name: String,
    pub domain_type: String,
    pub branch_key: Option<Vec<u8>>,
    pub input_schema: ProcessorSchema,
    pub output_schemas: Vec<ProcessorSchema>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcessorSchema {
    pub name: String,
    pub fields: Vec<ProcessorField>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcessorField {
    pub name: String,
    pub ty: ProcessorType,
    pub optional: bool,
    pub sensitive: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProcessorType {
    U8,
    I8,
    U16,
    I16,
    U32,
    I32,
    U64,
    I64,
    Bool,
    String,
    Bytes,
    Datetime,
    /// A `DURATION`: Arrow `Duration(Nanosecond)` values, each a signed 64-bit count of
    /// nanoseconds.
    Duration,
    /// An exact decimal whose precision also determines its Arrow storage width.
    Decimal(DecimalDigits),
    F32,
    F64,
    Array {
        element: Box<Self>,
        len: u32,
    },
    Vec {
        element: Box<Self>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AckToken(pub u64);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AckTokenSet {
    pub tokens: Vec<AckToken>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OutputRow {
    pub tokens: Vec<AckToken>,
    pub source_token: Option<AckToken>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NackSet {
    pub tokens: Vec<AckToken>,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageErrorSet {
    pub tokens: Vec<AckToken>,
    pub reason: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AckSidecar {
    pub rows: Vec<OutputRow>,
    pub acked: Vec<AckTokenSet>,
    pub nacked: Vec<NackSet>,
    pub message_errors: Vec<MessageErrorSet>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Envelope {
    Input {
        arrow_ipc_batch: Vec<u8>,
        acks: AckSidecar,
    },
    Output {
        generated_arrow_ipc_batch: Vec<u8>,
        outputs: Vec<RoutedOutput>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutedOutput {
    pub output_relay: String,
    pub columns: Vec<OutputColumnRef>,
    pub acks: AckSidecar,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutputColumnRef {
    Generated { column_index: u32 },
    Input { column_index: u32 },
    Uninitialized,
}

/// The state a guest saves for one branch.
///
/// A snapshot carries durable computation state only. Everything an instance uses to execute —
/// buffered input with its ACK tokens, output it has not emitted, timeout handles, and a latched
/// error — belongs to that instance and has no field here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GuestSnapshot {
    /// A `BranchInit` message of the branch configuration the instance was initialized with,
    /// which a restore checks against the state-bearing configuration of its new instance.
    /// The Rust SDK permits a domain rename when type, key, and schemas still match.
    pub init_metadata: Vec<u8>,
    /// The guest's durable computation state. Empty bytes are the state of a guest with nothing to
    /// carry over.
    pub application_state: Vec<u8>,
}

/// One state table a guest module declares.
///
/// The schema's name is the table's name and its fields are the table's columns, each with its
/// internal type, nullability and sensitivity. `allows_delete` and `allows_update` state whether
/// the table accepts `DELETE` and `UPDATE` statements; both default to false (read-only).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateTableDeclaration {
    pub schema: ProcessorSchema,
    pub allows_delete: bool,
    pub allows_update: bool,
}

/// The state tables a guest module declares, fixed for a module version. A guest that declares no
/// table returns an empty list (or zero bytes from `nervix_state_tables`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateTablesDeclaration {
    pub tables: Vec<StateTableDeclaration>,
}

/// One bounded scan step the host asks a guest for on a scratch instance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateScanRequest {
    pub table: String,
    /// Opaque guest position from an earlier scan reply, or `None` to start from the beginning.
    pub position: Option<Vec<u8>>,
    /// Maximum number of rows the guest should return in this batch.
    pub max_rows: u32,
}

/// One batch of rows returned by `nervix_scan_state_table`, with the guest's opaque next position
/// or `None` when the scan reached the end of the table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateScanReply {
    pub arrow_ipc_batch: Vec<u8>,
    pub next_position: Option<Vec<u8>>,
}

/// A verified scan reply whose Arrow IPC batch and optional position stay borrowed from the
/// message.
#[derive(Clone, Copy, Debug)]
pub struct StateScanReplyRef<'a>(wire::StateScanReply<'a>);

/// One request for a guest to delete matched rows from a declared state table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateDeleteRequest {
    pub table: String,
    pub arrow_ipc_batch: Vec<u8>,
}

/// One request for a guest to update matched rows in a declared state table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateUpdateRequest {
    pub table: String,
    pub current_arrow_ipc_batch: Vec<u8>,
    pub new_arrow_ipc_batch: Vec<u8>,
}

/// The guest's reply to `nervix_delete_state_rows` or `nervix_update_state_rows`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StateChangeReply {
    /// The guest applied the change and reports how many rows it changed.
    Changed { rows_changed: u64 },
    /// The guest refused the change, leaving the branch's state as it was.
    Refused { reason: String },
}

#[derive(Clone, Copy, Debug)]
pub enum EnvelopeRef<'a> {
    Input(InputEnvelopeRef<'a>),
    Output(OutputEnvelopeRef<'a>),
}

#[derive(Clone, Copy, Debug)]
pub struct InputEnvelopeRef<'a>(wire::InputEnvelope<'a>);

#[derive(Clone, Copy, Debug)]
pub struct OutputEnvelopeRef<'a>(wire::OutputEnvelope<'a>);

impl BranchInit {
    pub fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        self.encode_in(&mut builder);
        builder.finished_data().to_vec()
    }

    /// Encodes and finishes this message in the supplied FlatBuffer builder.
    pub fn encode_in<'a, A: Allocator + 'a>(&self, builder: &mut FlatBufferBuilder<'a, A>) {
        let payload = build_branch_init(builder, self);
        finish_message(
            builder,
            wire::MessagePayload::BranchInit,
            payload.as_union_value(),
        );
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let message = verified_message(bytes)?;
        let payload = message.payload_as_branch_init().ok_or_else(|| {
            Report::new(ProtocolError::UnexpectedPayload {
                expected: "branch init",
                actual: payload_name(message.payload_type()),
            })
        })?;
        decode_branch_init(payload)
    }
}

impl Envelope {
    pub fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        self.encode_in(&mut builder);
        builder.finished_data().to_vec()
    }

    /// Encodes and finishes this message in the supplied FlatBuffer builder.
    pub fn encode_in<'a, A: Allocator + 'a>(&self, builder: &mut FlatBufferBuilder<'a, A>) {
        match self {
            Self::Input {
                arrow_ipc_batch,
                acks,
            } => encode_input_in(builder, arrow_ipc_batch, acks),
            Self::Output {
                generated_arrow_ipc_batch,
                outputs,
            } => encode_output_in(builder, generated_arrow_ipc_batch, outputs),
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        EnvelopeRef::decode(bytes)?.to_owned()
    }
}

impl<'a> EnvelopeRef<'a> {
    pub fn decode(bytes: &'a [u8]) -> Result<Self, ProtocolError> {
        let message = verified_message(bytes)?;
        if let Some(input) = message.payload_as_input_envelope() {
            return Ok(Self::Input(InputEnvelopeRef(input)));
        }
        if let Some(output) = message.payload_as_output_envelope() {
            return Ok(Self::Output(OutputEnvelopeRef(output)));
        }
        Err(Report::new(ProtocolError::UnexpectedPayload {
            expected: "envelope",
            actual: payload_name(message.payload_type()),
        }))
    }

    pub fn to_owned(self) -> Result<Envelope, ProtocolError> {
        match self {
            Self::Input(input) => Ok(Envelope::Input {
                arrow_ipc_batch: input.arrow_ipc_batch().to_vec(),
                acks: input.acks(),
            }),
            Self::Output(output) => Ok(Envelope::Output {
                generated_arrow_ipc_batch: output.generated_arrow_ipc_batch().to_vec(),
                outputs: output.outputs()?,
            }),
        }
    }
}

impl<'a> InputEnvelopeRef<'a> {
    pub fn arrow_ipc_batch(self) -> &'a [u8] {
        self.0.arrow_ipc_batch().bytes()
    }

    pub fn acks(self) -> AckSidecar {
        decode_ack_sidecar(self.0.acks())
    }
}

impl<'a> OutputEnvelopeRef<'a> {
    pub fn generated_arrow_ipc_batch(self) -> &'a [u8] {
        self.0.generated_arrow_ipc_batch().bytes()
    }

    pub fn outputs(self) -> Result<Vec<RoutedOutput>, ProtocolError> {
        self.0.outputs().iter().map(decode_routed_output).collect()
    }
}

impl GuestSnapshot {
    pub fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        self.encode_in(&mut builder);
        builder.finished_data().to_vec()
    }

    /// Encodes and finishes this message in the supplied FlatBuffer builder.
    pub fn encode_in<'a, A: Allocator + 'a>(&self, builder: &mut FlatBufferBuilder<'a, A>) {
        let init_metadata = builder.create_vector(&self.init_metadata);
        let application_state = builder.create_vector(&self.application_state);
        let payload = wire::GuestSnapshot::create(
            builder,
            &wire::GuestSnapshotArgs {
                init_metadata: Some(init_metadata),
                application_state: Some(application_state),
            },
        );
        finish_message(
            builder,
            wire::MessagePayload::GuestSnapshot,
            payload.as_union_value(),
        );
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let message = verified_message(bytes)?;
        let snapshot = message.payload_as_guest_snapshot().ok_or_else(|| {
            Report::new(ProtocolError::UnexpectedPayload {
                expected: "guest snapshot",
                actual: payload_name(message.payload_type()),
            })
        })?;
        Ok(Self {
            init_metadata: snapshot.init_metadata().bytes().to_vec(),
            application_state: snapshot.application_state().bytes().to_vec(),
        })
    }
}

impl StateTablesDeclaration {
    pub fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        self.encode_in(&mut builder);
        builder.finished_data().to_vec()
    }

    /// Encodes and finishes this message in the supplied FlatBuffer builder.
    pub fn encode_in<'a, A: Allocator + 'a>(&self, builder: &mut FlatBufferBuilder<'a, A>) {
        let tables = self
            .tables
            .iter()
            .map(|table| build_state_table_declaration(builder, table))
            .collect::<Vec<_>>();
        let tables = builder.create_vector(&tables);
        let payload = wire::StateTablesDeclaration::create(
            builder,
            &wire::StateTablesDeclarationArgs {
                tables: Some(tables),
            },
        );
        finish_message(
            builder,
            wire::MessagePayload::StateTablesDeclaration,
            payload.as_union_value(),
        );
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let message = verified_message(bytes)?;
        let declaration = message
            .payload_as_state_tables_declaration()
            .ok_or_else(|| {
                Report::new(ProtocolError::UnexpectedPayload {
                    expected: "state tables declaration",
                    actual: payload_name(message.payload_type()),
                })
            })?;
        let mut tables = Vec::with_capacity(declaration.tables().len());
        for table in declaration.tables().iter() {
            tables.push(StateTableDeclaration {
                schema: decode_processor_schema(table.schema())?,
                allows_delete: table.allows_delete(),
                allows_update: table.allows_update(),
            });
        }
        Ok(Self { tables })
    }
}

impl StateScanRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        self.encode_in(&mut builder);
        builder.finished_data().to_vec()
    }

    /// Encodes and finishes this message in the supplied FlatBuffer builder.
    pub fn encode_in<'a, A: Allocator + 'a>(&self, builder: &mut FlatBufferBuilder<'a, A>) {
        let table = builder.create_string(&self.table);
        let position = self
            .position
            .as_deref()
            .map(|position| builder.create_vector(position));
        let payload = wire::StateScanRequest::create(
            builder,
            &wire::StateScanRequestArgs {
                table_name: Some(table),
                position,
                max_rows: self.max_rows,
            },
        );
        finish_message(
            builder,
            wire::MessagePayload::StateScanRequest,
            payload.as_union_value(),
        );
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let message = verified_message(bytes)?;
        let request = message.payload_as_state_scan_request().ok_or_else(|| {
            Report::new(ProtocolError::UnexpectedPayload {
                expected: "state scan request",
                actual: payload_name(message.payload_type()),
            })
        })?;
        let position = match request.position() {
            Some(position) => {
                let bytes = position.bytes();
                if bytes.len() > MAX_STATE_SCAN_POSITION_BYTES {
                    return Err(Report::new(ProtocolError::StateScanPositionTooLarge {
                        size: bytes.len(),
                        limit: MAX_STATE_SCAN_POSITION_BYTES,
                    }));
                }
                Some(bytes.to_vec())
            }
            None => None,
        };
        Ok(Self {
            table: request.table_name().to_string(),
            position,
            max_rows: request.max_rows(),
        })
    }
}

impl StateScanReply {
    pub fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        self.encode_in(&mut builder);
        builder.finished_data().to_vec()
    }

    /// Encodes and finishes this message in the supplied FlatBuffer builder.
    pub fn encode_in<'a, A: Allocator + 'a>(&self, builder: &mut FlatBufferBuilder<'a, A>) {
        let arrow_ipc_batch = builder.create_vector(&self.arrow_ipc_batch);
        let next_position = self
            .next_position
            .as_deref()
            .map(|position| builder.create_vector(position));
        let payload = wire::StateScanReply::create(
            builder,
            &wire::StateScanReplyArgs {
                arrow_ipc_batch: Some(arrow_ipc_batch),
                next_position,
            },
        );
        finish_message(
            builder,
            wire::MessagePayload::StateScanReply,
            payload.as_union_value(),
        );
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        Ok(StateScanReplyRef::decode(bytes)?.to_owned())
    }
}

impl<'a> StateScanReplyRef<'a> {
    pub fn decode(bytes: &'a [u8]) -> Result<Self, ProtocolError> {
        let message = verified_message(bytes)?;
        let reply = message.payload_as_state_scan_reply().ok_or_else(|| {
            Report::new(ProtocolError::UnexpectedPayload {
                expected: "state scan reply",
                actual: payload_name(message.payload_type()),
            })
        })?;
        if let Some(position) = reply.next_position()
            && position.bytes().len() > MAX_STATE_SCAN_POSITION_BYTES
        {
            return Err(Report::new(ProtocolError::StateScanPositionTooLarge {
                size: position.bytes().len(),
                limit: MAX_STATE_SCAN_POSITION_BYTES,
            }));
        }
        Ok(Self(reply))
    }

    pub fn arrow_ipc_batch(self) -> &'a [u8] {
        self.0.arrow_ipc_batch().bytes()
    }

    pub fn next_position(self) -> Option<&'a [u8]> {
        self.0.next_position().map(|position| position.bytes())
    }

    pub fn to_owned(self) -> StateScanReply {
        StateScanReply {
            arrow_ipc_batch: self.arrow_ipc_batch().to_vec(),
            next_position: self.next_position().map(|bytes| bytes.to_vec()),
        }
    }
}

impl StateDeleteRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        self.encode_in(&mut builder);
        builder.finished_data().to_vec()
    }

    /// Encodes and finishes this message in the supplied FlatBuffer builder.
    pub fn encode_in<'a, A: Allocator + 'a>(&self, builder: &mut FlatBufferBuilder<'a, A>) {
        let table = builder.create_string(&self.table);
        let arrow_ipc_batch = builder.create_vector(&self.arrow_ipc_batch);
        let payload = wire::StateDeleteRequest::create(
            builder,
            &wire::StateDeleteRequestArgs {
                table_name: Some(table),
                arrow_ipc_batch: Some(arrow_ipc_batch),
            },
        );
        finish_message(
            builder,
            wire::MessagePayload::StateDeleteRequest,
            payload.as_union_value(),
        );
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let message = verified_message(bytes)?;
        let request = message.payload_as_state_delete_request().ok_or_else(|| {
            Report::new(ProtocolError::UnexpectedPayload {
                expected: "state delete request",
                actual: payload_name(message.payload_type()),
            })
        })?;
        Ok(Self {
            table: request.table_name().to_string(),
            arrow_ipc_batch: request.arrow_ipc_batch().bytes().to_vec(),
        })
    }
}

impl StateUpdateRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        self.encode_in(&mut builder);
        builder.finished_data().to_vec()
    }

    /// Encodes and finishes this message in the supplied FlatBuffer builder.
    pub fn encode_in<'a, A: Allocator + 'a>(&self, builder: &mut FlatBufferBuilder<'a, A>) {
        let table = builder.create_string(&self.table);
        let current_arrow_ipc_batch = builder.create_vector(&self.current_arrow_ipc_batch);
        let new_arrow_ipc_batch = builder.create_vector(&self.new_arrow_ipc_batch);
        let payload = wire::StateUpdateRequest::create(
            builder,
            &wire::StateUpdateRequestArgs {
                table_name: Some(table),
                current_arrow_ipc_batch: Some(current_arrow_ipc_batch),
                new_arrow_ipc_batch: Some(new_arrow_ipc_batch),
            },
        );
        finish_message(
            builder,
            wire::MessagePayload::StateUpdateRequest,
            payload.as_union_value(),
        );
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let message = verified_message(bytes)?;
        let request = message.payload_as_state_update_request().ok_or_else(|| {
            Report::new(ProtocolError::UnexpectedPayload {
                expected: "state update request",
                actual: payload_name(message.payload_type()),
            })
        })?;
        Ok(Self {
            table: request.table_name().to_string(),
            current_arrow_ipc_batch: request.current_arrow_ipc_batch().bytes().to_vec(),
            new_arrow_ipc_batch: request.new_arrow_ipc_batch().bytes().to_vec(),
        })
    }
}

impl StateChangeReply {
    pub fn encode(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        self.encode_in(&mut builder);
        builder.finished_data().to_vec()
    }

    /// Encodes and finishes this message in the supplied FlatBuffer builder.
    pub fn encode_in<'a, A: Allocator + 'a>(&self, builder: &mut FlatBufferBuilder<'a, A>) {
        let (rows_changed, refused, refusal_reason) = match self {
            Self::Changed { rows_changed } => (*rows_changed, false, None),
            Self::Refused { reason } => (0, true, Some(builder.create_string(reason))),
        };
        let payload = wire::StateChangeReply::create(
            builder,
            &wire::StateChangeReplyArgs {
                rows_changed,
                refused,
                refusal_reason,
            },
        );
        finish_message(
            builder,
            wire::MessagePayload::StateChangeReply,
            payload.as_union_value(),
        );
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let message = verified_message(bytes)?;
        let reply = message.payload_as_state_change_reply().ok_or_else(|| {
            Report::new(ProtocolError::UnexpectedPayload {
                expected: "state change reply",
                actual: payload_name(message.payload_type()),
            })
        })?;
        if reply.refused() {
            if reply.rows_changed() != 0 {
                return Err(Report::new(ProtocolError::InvalidStateChangeReply));
            }
            Ok(Self::Refused {
                reason: reply.refusal_reason().unwrap_or_default().to_string(),
            })
        } else {
            if reply.refusal_reason().is_some() {
                return Err(Report::new(ProtocolError::InvalidStateChangeReply));
            }
            Ok(Self::Changed {
                rows_changed: reply.rows_changed(),
            })
        }
    }
}

fn verified_message(bytes: &[u8]) -> Result<wire::Message<'_>, ProtocolError> {
    let Some(prefix) = bytes.get(..4) else {
        return Err(Report::new(ProtocolError::LengthMismatch {
            declared: 0,
            actual: bytes.len(),
        }));
    };
    let declared = u32::from_le_bytes(
        prefix
            .try_into()
            .verified("the let-else above returned unless the split produced a four-byte prefix"),
    );
    let declared = usize::try_from(declared)
        .assured("u32 fits usize on every architecture supported by the WASM protocol");
    let actual = bytes
        .len()
        .checked_sub(4)
        .verified("the let-else above returned unless the buffer holds a four-byte prefix");
    if declared != actual {
        return Err(Report::new(ProtocolError::LengthMismatch {
            declared,
            actual,
        }));
    }
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a size-prefixed FlatBuffer starts with its 4-byte size prefix, 4-byte root \
                      offset and 4-byte file identifier, so a shorter message carries no \
                      identifier"
        )
    )]
    const HEADER_BYTES: usize =
        flatbuffers::SIZE_SIZEPREFIX + flatbuffers::SIZE_UOFFSET + FILE_IDENTIFIER.len();
    if bytes.len() < HEADER_BYTES || !wire::message_size_prefixed_buffer_has_identifier(bytes) {
        return Err(Report::new(ProtocolError::InvalidIdentifier));
    }
    wire::size_prefixed_root_as_message(bytes)
        .map_err(|source| Report::new(ProtocolError::InvalidFlatbuffer(source)))
}

/// Encodes and finishes an input envelope in the supplied FlatBuffer builder.
pub fn encode_input_in<'a, A: Allocator + 'a>(
    builder: &mut FlatBufferBuilder<'a, A>,
    arrow_ipc_batch: &[u8],
    acks: &AckSidecar,
) {
    let arrow_ipc_batch = builder.create_vector(arrow_ipc_batch);
    let acks = build_ack_sidecar(builder, acks);
    let input = wire::InputEnvelope::create(
        builder,
        &wire::InputEnvelopeArgs {
            arrow_ipc_batch: Some(arrow_ipc_batch),
            acks: Some(acks),
        },
    );
    finish_message(
        builder,
        wire::MessagePayload::InputEnvelope,
        input.as_union_value(),
    );
}

/// Encodes and finishes an output envelope in the supplied FlatBuffer builder.
pub fn encode_output_in<'a, A: Allocator + 'a>(
    builder: &mut FlatBufferBuilder<'a, A>,
    generated_arrow_ipc_batch: &[u8],
    outputs: &[RoutedOutput],
) {
    let generated_arrow_ipc_batch = builder.create_vector(generated_arrow_ipc_batch);
    let outputs = outputs
        .iter()
        .map(|output| build_routed_output(builder, output))
        .collect::<Vec<_>>();
    let outputs = builder.create_vector(&outputs);
    let output = wire::OutputEnvelope::create(
        builder,
        &wire::OutputEnvelopeArgs {
            generated_arrow_ipc_batch: Some(generated_arrow_ipc_batch),
            outputs: Some(outputs),
        },
    );
    finish_message(
        builder,
        wire::MessagePayload::OutputEnvelope,
        output.as_union_value(),
    );
}

fn finish_message<'a, A: Allocator + 'a>(
    builder: &mut FlatBufferBuilder<'a, A>,
    payload_type: wire::MessagePayload,
    payload: WIPOffset<flatbuffers::UnionWIPOffset>,
) {
    let message = wire::Message::create(
        builder,
        &wire::MessageArgs {
            payload_type,
            payload: Some(payload),
        },
    );
    wire::finish_size_prefixed_message_buffer(builder, message);
}

fn payload_name(payload: wire::MessagePayload) -> &'static str {
    payload.variant_name().unwrap_or("unknown")
}

fn build_branch_init<'a, A: Allocator + 'a>(
    builder: &mut FlatBufferBuilder<'a, A>,
    init: &BranchInit,
) -> WIPOffset<wire::BranchInit<'a>> {
    let domain_name = builder.create_string(&init.domain_name);
    let domain_type = builder.create_string(&init.domain_type);
    let branch_key = init
        .branch_key
        .as_deref()
        .map(|branch_key| builder.create_vector(branch_key));
    let input_schema = build_processor_schema(builder, &init.input_schema);
    let output_schemas = init
        .output_schemas
        .iter()
        .map(|schema| build_processor_schema(builder, schema))
        .collect::<Vec<_>>();
    let output_schemas = builder.create_vector(&output_schemas);
    wire::BranchInit::create(
        builder,
        &wire::BranchInitArgs {
            domain_name: Some(domain_name),
            domain_type: Some(domain_type),
            branch_key,
            input_schema: Some(input_schema),
            output_schemas: Some(output_schemas),
        },
    )
}

fn build_state_table_declaration<'a, A: Allocator + 'a>(
    builder: &mut FlatBufferBuilder<'a, A>,
    table: &StateTableDeclaration,
) -> WIPOffset<wire::StateTableDeclaration<'a>> {
    let schema = build_processor_schema(builder, &table.schema);
    wire::StateTableDeclaration::create(
        builder,
        &wire::StateTableDeclarationArgs {
            schema: Some(schema),
            allows_delete: table.allows_delete,
            allows_update: table.allows_update,
        },
    )
}

fn build_processor_schema<'a, A: Allocator + 'a>(
    builder: &mut FlatBufferBuilder<'a, A>,
    schema: &ProcessorSchema,
) -> WIPOffset<wire::ProcessorSchema<'a>> {
    let name = builder.create_string(&schema.name);
    let fields = schema
        .fields
        .iter()
        .map(|field| {
            let name = builder.create_string(&field.name);
            let ty = build_processor_type(builder, &field.ty);
            wire::ProcessorField::create(
                builder,
                &wire::ProcessorFieldArgs {
                    name: Some(name),
                    type_: Some(ty),
                    optional: field.optional,
                    sensitive: field.sensitive,
                },
            )
        })
        .collect::<Vec<_>>();
    let fields = builder.create_vector(&fields);
    wire::ProcessorSchema::create(
        builder,
        &wire::ProcessorSchemaArgs {
            name: Some(name),
            fields: Some(fields),
        },
    )
}

fn build_processor_type<'a, A: Allocator + 'a>(
    builder: &mut FlatBufferBuilder<'a, A>,
    ty: &ProcessorType,
) -> WIPOffset<wire::ProcessorType<'a>> {
    let mut args = wire::ProcessorTypeArgs::default();
    args.kind = match ty {
        ProcessorType::U8 => wire::ProcessorTypeKind::U8,
        ProcessorType::I8 => wire::ProcessorTypeKind::I8,
        ProcessorType::U16 => wire::ProcessorTypeKind::U16,
        ProcessorType::I16 => wire::ProcessorTypeKind::I16,
        ProcessorType::U32 => wire::ProcessorTypeKind::U32,
        ProcessorType::I32 => wire::ProcessorTypeKind::I32,
        ProcessorType::U64 => wire::ProcessorTypeKind::U64,
        ProcessorType::I64 => wire::ProcessorTypeKind::I64,
        ProcessorType::Bool => wire::ProcessorTypeKind::Bool,
        ProcessorType::String => wire::ProcessorTypeKind::String,
        ProcessorType::Bytes => wire::ProcessorTypeKind::Bytes,
        ProcessorType::Datetime => wire::ProcessorTypeKind::Datetime,
        ProcessorType::Duration => wire::ProcessorTypeKind::Duration,
        ProcessorType::F32 => wire::ProcessorTypeKind::F32,
        ProcessorType::F64 => wire::ProcessorTypeKind::F64,
        ProcessorType::Decimal(digits) => {
            args.decimal_precision = digits.precision();
            args.decimal_scale = digits.scale();
            wire::ProcessorTypeKind::Decimal
        }
        ProcessorType::Array { element, len } => {
            args.element = Some(build_processor_type(builder, element));
            args.array_len = *len;
            wire::ProcessorTypeKind::Array
        }
        ProcessorType::Vec { element } => {
            args.element = Some(build_processor_type(builder, element));
            wire::ProcessorTypeKind::Vec
        }
    };
    wire::ProcessorType::create(builder, &args)
}

fn build_ack_sidecar<'a, A: Allocator + 'a>(
    builder: &mut FlatBufferBuilder<'a, A>,
    sidecar: &AckSidecar,
) -> WIPOffset<wire::AckSidecar<'a>> {
    let rows = sidecar
        .rows
        .iter()
        .map(|row| {
            let tokens = row.tokens.iter().map(|token| token.0).collect::<Vec<_>>();
            let tokens = builder.create_vector(&tokens);
            wire::OutputRow::create(
                builder,
                &wire::OutputRowArgs {
                    tokens: Some(tokens),
                    source_token: row.source_token.map(|token| token.0),
                },
            )
        })
        .collect::<Vec<_>>();
    let rows = builder.create_vector(&rows);
    let acked = sidecar
        .acked
        .iter()
        .map(|set| {
            let tokens = set.tokens.iter().map(|token| token.0).collect::<Vec<_>>();
            let tokens = builder.create_vector(&tokens);
            wire::AckTokenSet::create(
                builder,
                &wire::AckTokenSetArgs {
                    tokens: Some(tokens),
                },
            )
        })
        .collect::<Vec<_>>();
    let acked = builder.create_vector(&acked);
    let nacked = sidecar
        .nacked
        .iter()
        .map(|set| {
            let tokens = set.tokens.iter().map(|token| token.0).collect::<Vec<_>>();
            let tokens = builder.create_vector(&tokens);
            let reason = builder.create_string(&set.reason);
            wire::NackSet::create(
                builder,
                &wire::NackSetArgs {
                    tokens: Some(tokens),
                    reason: Some(reason),
                },
            )
        })
        .collect::<Vec<_>>();
    let nacked = builder.create_vector(&nacked);
    let message_errors = sidecar
        .message_errors
        .iter()
        .map(|set| {
            let tokens = set.tokens.iter().map(|token| token.0).collect::<Vec<_>>();
            let tokens = builder.create_vector(&tokens);
            let reason = builder.create_string(&set.reason);
            wire::MessageErrorSet::create(
                builder,
                &wire::MessageErrorSetArgs {
                    tokens: Some(tokens),
                    reason: Some(reason),
                },
            )
        })
        .collect::<Vec<_>>();
    let message_errors = builder.create_vector(&message_errors);
    wire::AckSidecar::create(
        builder,
        &wire::AckSidecarArgs {
            rows: Some(rows),
            acked: Some(acked),
            nacked: Some(nacked),
            message_errors: Some(message_errors),
        },
    )
}

fn build_routed_output<'a, A: Allocator + 'a>(
    builder: &mut FlatBufferBuilder<'a, A>,
    output: &RoutedOutput,
) -> WIPOffset<wire::RoutedOutput<'a>> {
    let output_relay = builder.create_string(&output.output_relay);
    let columns = output
        .columns
        .iter()
        .map(|column| {
            let (source, column_index) = match column {
                OutputColumnRef::Generated { column_index } => {
                    (wire::ColumnSource::Generated, *column_index)
                }
                OutputColumnRef::Input { column_index } => {
                    (wire::ColumnSource::Input, *column_index)
                }
                OutputColumnRef::Uninitialized => (wire::ColumnSource::Uninitialized, 0),
            };
            wire::OutputColumnRef::create(
                builder,
                &wire::OutputColumnRefArgs {
                    source,
                    column_index,
                },
            )
        })
        .collect::<Vec<_>>();
    let columns = builder.create_vector(&columns);
    let acks = build_ack_sidecar(builder, &output.acks);
    wire::RoutedOutput::create(
        builder,
        &wire::RoutedOutputArgs {
            output_relay: Some(output_relay),
            columns: Some(columns),
            acks: Some(acks),
        },
    )
}

fn decode_branch_init(init: wire::BranchInit<'_>) -> Result<BranchInit, ProtocolError> {
    Ok(BranchInit {
        domain_name: init.domain_name().to_string(),
        domain_type: init.domain_type().to_string(),
        branch_key: init.branch_key().map(|key| key.bytes().to_vec()),
        input_schema: decode_processor_schema(init.input_schema())?,
        output_schemas: init
            .output_schemas()
            .iter()
            .map(decode_processor_schema)
            .collect::<Result<_, _>>()?,
    })
}

fn decode_processor_schema(
    schema: wire::ProcessorSchema<'_>,
) -> Result<ProcessorSchema, ProtocolError> {
    Ok(ProcessorSchema {
        name: schema.name().to_string(),
        fields: schema
            .fields()
            .iter()
            .map(|field| {
                Ok(ProcessorField {
                    name: field.name().to_string(),
                    ty: decode_processor_type(field.type_())?,
                    optional: field.optional(),
                    sensitive: field.sensitive(),
                })
            })
            .collect::<Result<_, ProtocolError>>()?,
    })
}

fn decode_processor_type(ty: wire::ProcessorType<'_>) -> Result<ProcessorType, ProtocolError> {
    let scalar = match ty.kind() {
        wire::ProcessorTypeKind::U8 => ProcessorType::U8,
        wire::ProcessorTypeKind::I8 => ProcessorType::I8,
        wire::ProcessorTypeKind::U16 => ProcessorType::U16,
        wire::ProcessorTypeKind::I16 => ProcessorType::I16,
        wire::ProcessorTypeKind::U32 => ProcessorType::U32,
        wire::ProcessorTypeKind::I32 => ProcessorType::I32,
        wire::ProcessorTypeKind::U64 => ProcessorType::U64,
        wire::ProcessorTypeKind::I64 => ProcessorType::I64,
        wire::ProcessorTypeKind::Bool => ProcessorType::Bool,
        wire::ProcessorTypeKind::String => ProcessorType::String,
        wire::ProcessorTypeKind::Bytes => ProcessorType::Bytes,
        wire::ProcessorTypeKind::Datetime => ProcessorType::Datetime,
        wire::ProcessorTypeKind::Duration => ProcessorType::Duration,
        wire::ProcessorTypeKind::Decimal => {
            let precision = ty.decimal_precision();
            let scale = ty.decimal_scale();
            let digits = DecimalDigits::new(u64::from(precision), u64::from(scale))
                .map_err(Report::new)
                .change_context(ProtocolError::InvalidDecimalDigits { precision, scale })?;
            ProcessorType::Decimal(digits)
        }
        wire::ProcessorTypeKind::F32 => ProcessorType::F32,
        wire::ProcessorTypeKind::F64 => ProcessorType::F64,
        wire::ProcessorTypeKind::Array => {
            let element = ty
                .element()
                .ok_or_else(|| Report::new(ProtocolError::MissingElementType { kind: "array" }))?;
            ProcessorType::Array {
                element: Box::new(decode_processor_type(element)?),
                len: ty.array_len(),
            }
        }
        wire::ProcessorTypeKind::Vec => {
            let element = ty
                .element()
                .ok_or_else(|| Report::new(ProtocolError::MissingElementType { kind: "vec" }))?;
            ProcessorType::Vec {
                element: Box::new(decode_processor_type(element)?),
            }
        }
        unknown => {
            return Err(Report::new(ProtocolError::UnknownEnum {
                kind: "processor type",
                value: unknown.0,
            }));
        }
    };
    Ok(scalar)
}

fn decode_ack_sidecar(sidecar: wire::AckSidecar<'_>) -> AckSidecar {
    AckSidecar {
        rows: sidecar
            .rows()
            .iter()
            .map(|row| OutputRow {
                tokens: row.tokens().iter().map(AckToken).collect(),
                source_token: row.source_token().map(AckToken),
            })
            .collect(),
        acked: sidecar
            .acked()
            .iter()
            .map(|set| AckTokenSet {
                tokens: set.tokens().iter().map(AckToken).collect(),
            })
            .collect(),
        nacked: sidecar
            .nacked()
            .iter()
            .map(|set| NackSet {
                tokens: set.tokens().iter().map(AckToken).collect(),
                reason: set.reason().to_string(),
            })
            .collect(),
        message_errors: sidecar
            .message_errors()
            .iter()
            .map(|set| MessageErrorSet {
                tokens: set.tokens().iter().map(AckToken).collect(),
                reason: set.reason().to_string(),
            })
            .collect(),
    }
}

fn decode_routed_output(output: wire::RoutedOutput<'_>) -> Result<RoutedOutput, ProtocolError> {
    Ok(RoutedOutput {
        output_relay: output.output_relay().to_string(),
        columns: output
            .columns()
            .iter()
            .map(|column| match column.source() {
                wire::ColumnSource::Input => Ok(OutputColumnRef::Input {
                    column_index: column.column_index(),
                }),
                wire::ColumnSource::Generated => Ok(OutputColumnRef::Generated {
                    column_index: column.column_index(),
                }),
                wire::ColumnSource::Uninitialized => {
                    if column.column_index() == 0 {
                        Ok(OutputColumnRef::Uninitialized)
                    } else {
                        Err(Report::new(
                            ProtocolError::InvalidUninitializedColumnIndex {
                                column_index: column.column_index(),
                            },
                        ))
                    }
                }
                unknown => Err(Report::new(ProtocolError::UnknownEnum {
                    kind: "output column source",
                    value: unknown.0,
                })),
            })
            .collect::<Result<_, _>>()?,
        acks: decode_ack_sidecar(output.acks()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sidecar() -> AckSidecar {
        AckSidecar {
            rows: vec![OutputRow {
                tokens: vec![AckToken(7), AckToken(8)],
                source_token: Some(AckToken(7)),
            }],
            acked: vec![AckTokenSet {
                tokens: vec![AckToken(9)],
            }],
            nacked: vec![NackSet {
                tokens: vec![AckToken(10)],
                reason: "retry".to_string(),
            }],
            message_errors: vec![MessageErrorSet {
                tokens: vec![AckToken(11)],
                reason: "invalid".to_string(),
            }],
        }
    }

    #[test]
    fn a_frame_that_fails_verification_names_the_verifier_error_once() {
        // A size prefix and identifier that pass, around a root offset outside the buffer.
        let mut bytes = 8_u32.to_le_bytes().to_vec();
        bytes.extend_from_slice(&0xFFFF_u32.to_le_bytes());
        bytes.extend_from_slice(FILE_IDENTIFIER.as_bytes());
        let error = EnvelopeRef::decode(&bytes).expect_err("the root offset is outside the frame");
        let ProtocolError::InvalidFlatbuffer(cause) = error.current_context() else {
            panic!("the frame must fail verification: {error:?}");
        };
        let cause = cause.to_string();

        assert_eq!(
            format!("{error:#}"),
            format!("WASM FlatBuffer failed verification: {cause}")
        );
    }

    #[test]
    fn input_envelope_round_trips_and_borrows_arrow_bytes() {
        let envelope = Envelope::Input {
            arrow_ipc_batch: vec![0, 1, 2, 255],
            acks: sidecar(),
        };
        let encoded = envelope.encode();
        assert_eq!(&encoded[8..12], FILE_IDENTIFIER.as_bytes());

        let EnvelopeRef::Input(view) = EnvelopeRef::decode(&encoded).expect("must decode") else {
            panic!("expected input view");
        };
        assert_eq!(view.arrow_ipc_batch(), [0, 1, 2, 255]);
        let start = encoded.as_ptr().addr();
        let end = start + encoded.len();
        let borrowed = view.arrow_ipc_batch().as_ptr().addr();
        assert!((start..end).contains(&borrowed));
        assert_eq!(Envelope::decode(&encoded).expect("must own"), envelope);
    }

    #[test]
    fn uninitialized_output_column_round_trips() {
        let envelope = Envelope::Output {
            generated_arrow_ipc_batch: Vec::new(),
            outputs: vec![RoutedOutput {
                output_relay: "events".to_string(),
                columns: vec![OutputColumnRef::Uninitialized],
                acks: sidecar(),
            }],
        };

        let encoded = envelope.encode();

        assert_eq!(Envelope::decode(&encoded).expect("must decode"), envelope);
    }

    #[test]
    fn uninitialized_output_column_rejects_nonzero_index() {
        let mut builder = FlatBufferBuilder::new();
        let column = wire::OutputColumnRef::create(
            &mut builder,
            &wire::OutputColumnRefArgs {
                source: wire::ColumnSource::Uninitialized,
                column_index: 1,
            },
        );
        let columns = builder.create_vector(&[column]);
        let output_relay = builder.create_string("events");
        let acks = build_ack_sidecar(&mut builder, &AckSidecar::default());
        let routed = wire::RoutedOutput::create(
            &mut builder,
            &wire::RoutedOutputArgs {
                output_relay: Some(output_relay),
                columns: Some(columns),
                acks: Some(acks),
            },
        );
        let outputs = builder.create_vector(&[routed]);
        let generated = builder.create_vector::<u8>(&[]);
        let output = wire::OutputEnvelope::create(
            &mut builder,
            &wire::OutputEnvelopeArgs {
                generated_arrow_ipc_batch: Some(generated),
                outputs: Some(outputs),
            },
        );
        finish_message(
            &mut builder,
            wire::MessagePayload::OutputEnvelope,
            output.as_union_value(),
        );
        let encoded = builder.finished_data().to_vec();

        let error = Envelope::decode(&encoded).expect_err("column index must be zero");
        assert!(matches!(
            error.current_context(),
            ProtocolError::InvalidUninitializedColumnIndex { column_index: 1 }
        ));
    }

    fn branch_init() -> BranchInit {
        BranchInit {
            domain_name: "events".to_string(),
            domain_type: "runtime".to_string(),
            branch_key: Some(b"tenant=alpha".to_vec()),
            input_schema: ProcessorSchema {
                name: "input_events".to_string(),
                fields: vec![ProcessorField {
                    name: "value".to_string(),
                    ty: ProcessorType::I32,
                    optional: false,
                    sensitive: false,
                }],
            },
            output_schemas: Vec::new(),
        }
    }

    #[test]
    fn bytes_processor_types_round_trip_in_branch_metadata() {
        let mut init = branch_init();
        init.input_schema.fields[0].ty = ProcessorType::Vec {
            element: Box::new(ProcessorType::Bytes),
        };
        init.output_schemas.push(ProcessorSchema {
            name: "binary_output".to_string(),
            fields: vec![ProcessorField {
                name: "payload".to_string(),
                ty: ProcessorType::Bytes,
                optional: true,
                sensitive: true,
            }],
        });
        let decoded = BranchInit::decode(&init.encode())
            .verified("the branch metadata was just encoded with current BYTES types");
        assert_eq!(decoded, init);
    }

    #[test]
    fn guest_snapshot_round_trips_its_init_metadata_and_application_state() {
        let snapshot = GuestSnapshot {
            init_metadata: branch_init().encode(),
            application_state: 7_u64.to_le_bytes().to_vec(),
        };

        let encoded = snapshot.encode();

        assert_eq!(
            GuestSnapshot::decode(&encoded).expect("must decode"),
            snapshot
        );
    }

    #[test]
    fn guest_snapshot_keeps_empty_application_state_inside_its_envelope() {
        let snapshot = GuestSnapshot {
            init_metadata: branch_init().encode(),
            application_state: Vec::new(),
        };

        let encoded = snapshot.encode();

        assert!(!encoded.is_empty());
        assert_eq!(
            GuestSnapshot::decode(&encoded).expect("must decode"),
            snapshot
        );
    }

    #[test]
    fn guest_snapshot_decoding_rejects_another_message() {
        let encoded = branch_init().encode();

        let error = GuestSnapshot::decode(&encoded).expect_err("this is branch metadata");
        assert!(matches!(
            error.current_context(),
            ProtocolError::UnexpectedPayload {
                expected: "guest snapshot",
                actual: "BranchInit",
            }
        ));
    }

    #[test]
    fn branch_metadata_decoding_reports_the_actual_payload() {
        let encoded = GuestSnapshot {
            init_metadata: vec![],
            application_state: vec![],
        }
        .encode();

        let error = BranchInit::decode(&encoded).expect_err("a snapshot is not branch metadata");
        assert!(matches!(
            error.current_context(),
            ProtocolError::UnexpectedPayload {
                expected: "branch init",
                actual: "GuestSnapshot",
            }
        ));
    }

    #[test]
    fn envelope_decoding_reports_the_actual_payload() {
        let encoded = branch_init().encode();

        let error = EnvelopeRef::decode(&encoded).expect_err("branch metadata is not an envelope");
        assert!(matches!(
            error.current_context(),
            ProtocolError::UnexpectedPayload {
                expected: "envelope",
                actual: "BranchInit",
            }
        ));
    }

    #[test]
    fn every_saved_state_rejection_is_read_back_from_its_own_code() {
        let rejections = [
            SavedStateRejection::SnapshotEnvelope,
            SavedStateRejection::ApplicationState,
        ];

        for rejection in rejections {
            assert_eq!(
                SavedStateRejection::from_code(rejection.code()),
                Some(rejection)
            );
        }
    }

    #[test]
    fn a_failed_restore_code_is_not_a_saved_state_rejection() {
        for code in [0, -1, -2, -3, -4, -5, -6] {
            assert_eq!(SavedStateRejection::from_code(code), None);
        }
    }

    #[test]
    fn every_state_reset_request_answer_is_read_back_from_its_own_code() {
        let answers = [
            StateResetRequestAnswer::Accepted,
            StateResetRequestAnswer::Refused,
        ];

        for answer in answers {
            assert_eq!(
                StateResetRequestAnswer::from_code(answer.code()),
                Some(answer)
            );
        }
    }

    #[test]
    fn a_state_reset_request_answer_never_shares_a_code_with_a_saved_state_rejection() {
        for rejection in [
            SavedStateRejection::SnapshotEnvelope,
            SavedStateRejection::ApplicationState,
        ] {
            assert_eq!(StateResetRequestAnswer::from_code(rejection.code()), None);
        }
        assert_eq!(
            SavedStateRejection::from_code(StateResetRequestAnswer::Refused.code()),
            None
        );
    }

    #[test]
    fn invalid_identifier_is_rejected_before_traversal() {
        let mut encoded = Envelope::Input {
            arrow_ipc_batch: Vec::new(),
            acks: AckSidecar::default(),
        }
        .encode();
        encoded[8..12].copy_from_slice(b"CBOR");
        let error = EnvelopeRef::decode(&encoded).expect_err("the identifier is invalid");
        assert!(matches!(
            error.current_context(),
            ProtocolError::InvalidIdentifier
        ));
    }
}
