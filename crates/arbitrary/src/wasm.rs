//! Bounded current guest messages shared by protocol, native host and SDK properties.
//!
//! Layer: test harness.
//! - **Owns.** Replayable protocol metadata, opaque byte vectors and synthetic callback sidecars.
//! - **Depends on.** Vocabulary generators and the production guest protocol.
//! - **Must not know.** Arrow payload interpretation, live ACK guards or checkpoint durability.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_models::{DecimalType, DecimalValue};
use nervix_wasm_protocol::{
    AckSidecar, AckToken, AckTokenSet, BranchInit, DecimalDigits, Envelope, GuestSnapshot,
    MessageErrorSet, NackSet, OutputColumnRef, OutputRow, ProcessorField, ProcessorSchema,
    ProcessorType, RoutedOutput, StateChangeReply, StateDeleteRequest, StateScanReply,
    StateScanRequest, StateTableDeclaration, StateTablesDeclaration, StateUpdateRequest,
};

use crate::{Arbitrary, Domain, Entropy};

/// At most four routes/sidecar sets or state sections, six tokens per set, sixteen fields and type
/// depth three.
pub struct WasmValues<'a> {
    arbitrary: Arbitrary<'a>,
}

impl<'a> WasmValues<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self {
            arbitrary: Arbitrary::new(bytes, Domain::Vocabulary),
        }
    }

    pub fn entropy(&mut self) -> &mut Entropy<'a> {
        self.arbitrary.entropy()
    }

    pub fn decimal_value(&mut self, digits: DecimalDigits) -> DecimalValue {
        self.arbitrary.decimal_value(DecimalType::from(digits))
    }

    pub fn bytes(&mut self) -> Vec<u8> {
        let count = self.entropy().count(128);
        (0..count).map(|_| self.entropy().byte()).collect()
    }

    pub fn branch_key(&mut self) -> Option<Vec<u8>> {
        if !self.entropy().flag() {
            return None;
        }
        let sequence = self.entropy().any_u64();
        let tenant = self.arbitrary.name_text();
        Some(format!("{{\"sequence\":{sequence},\"tenant\":\"{tenant}\"}}").into_bytes())
    }

    pub fn branch_init(&mut self) -> BranchInit {
        let domain_name = self.arbitrary.name_text();
        let domain_type = self
            .entropy()
            .pick(["runtime", "PACED", "UNPACED"])
            .to_string();
        let branch_key = self.branch_key();
        let input_schema = self.schema();
        let count = self.entropy().count(4);
        let output_schemas = (0..count).map(|_| self.schema()).collect();
        BranchInit {
            domain_name,
            domain_type,
            branch_key,
            input_schema,
            output_schemas,
        }
    }

    pub fn schema(&mut self) -> ProcessorSchema {
        let name = self.arbitrary.name_text();
        let count = self.entropy().count(16);
        let mut fields = Vec::new();
        for index in 0..count {
            let ty = self.processor_type(3);
            fields.push(ProcessorField {
                name: format!("field_{index}"),
                ty,
                optional: self.entropy().flag(),
                sensitive: self.entropy().flag(),
            });
        }
        ProcessorSchema { name, fields }
    }

    /// How many scalar kinds [`WasmValues::scalar`] selects among.
    pub const SCALAR_KINDS: u8 = 16;
    const DECIMAL_KIND: u8 = 15;
    /// The selector of an `ARRAY`, the first kind after the scalars.
    pub const ARRAY_KIND: u8 = Self::SCALAR_KINDS;
    /// The selector of a `VEC`, the last kind.
    pub const VEC_KIND: u8 = Self::SCALAR_KINDS + 1;

    pub fn processor_type(&mut self, depth: u8) -> ProcessorType {
        let kinds = if depth == 0 {
            Self::SCALAR_KINDS
        } else {
            Self::VEC_KIND + 1
        };
        let kind = self.entropy().byte() % kinds;
        match kind {
            Self::DECIMAL_KIND => ProcessorType::Decimal(self.arbitrary.decimal_type().digits()),
            Self::ARRAY_KIND => ProcessorType::Array {
                element: Box::new(self.processor_type(depth - 1)),
                len: u32::try_from(self.entropy().boundary_biased(0..=u64::from(u32::MAX)))
                    .verified("the range ends at u32::MAX"),
            },
            Self::VEC_KIND => ProcessorType::Vec {
                element: Box::new(self.processor_type(depth - 1)),
            },
            _ => Self::scalar(kind),
        }
    }

    /// One representative of each [`WasmValues::SCALAR_KINDS`] scalar kind.
    pub fn scalar(kind: u8) -> ProcessorType {
        match kind {
            0 => ProcessorType::U8,
            1 => ProcessorType::I8,
            2 => ProcessorType::U16,
            3 => ProcessorType::I16,
            4 => ProcessorType::U32,
            5 => ProcessorType::I32,
            6 => ProcessorType::U64,
            7 => ProcessorType::I64,
            8 => ProcessorType::Bool,
            9 => ProcessorType::String,
            10 => ProcessorType::Datetime,
            11 => ProcessorType::F32,
            12 => ProcessorType::F64,
            13 => ProcessorType::Bytes,
            14 => ProcessorType::Duration,
            Self::DECIMAL_KIND => ProcessorType::Decimal(
                DecimalDigits::new(40, 4).assured("40 digits include four fractional digits"),
            ),
            _ => panic!("a scalar selector must be below SCALAR_KINDS"),
        }
    }

    pub fn tokens(&mut self) -> Vec<AckToken> {
        let count = self.entropy().count(6);
        (0..count)
            .map(|_| AckToken(self.entropy().any_u64()))
            .collect()
    }

    pub fn sidecar(&mut self) -> AckSidecar {
        let mut sidecar = AckSidecar::default();
        for _ in 0..self.entropy().count(4) {
            let tokens = self.tokens();
            let source_token = if self.entropy().flag() {
                Some(AckToken(self.entropy().any_u64()))
            } else {
                None
            };
            sidecar.rows.push(OutputRow {
                tokens,
                source_token,
            });
        }
        for _ in 0..self.entropy().count(4) {
            sidecar.acked.push(AckTokenSet {
                tokens: self.tokens(),
            });
        }
        for _ in 0..self.entropy().count(4) {
            sidecar.nacked.push(NackSet {
                tokens: self.tokens(),
                reason: self.arbitrary.string(),
            });
        }
        for _ in 0..self.entropy().count(4) {
            sidecar.message_errors.push(MessageErrorSet {
                tokens: self.tokens(),
                reason: self.arbitrary.string(),
            });
        }
        sidecar
    }

    pub fn outputs(&mut self) -> Vec<RoutedOutput> {
        let count = self.entropy().count(4);
        let mut outputs = Vec::new();
        for _ in 0..count {
            let output_relay = self.arbitrary.name_text();
            let mut columns = Vec::new();
            for _ in 0..self.entropy().count(8) {
                let column_index =
                    u32::try_from(self.entropy().boundary_biased(0..=u64::from(u32::MAX)))
                        .verified("the range ends at u32::MAX");
                columns.push(self.entropy().pick([
                    OutputColumnRef::Input { column_index },
                    OutputColumnRef::Generated { column_index },
                    OutputColumnRef::Uninitialized,
                ]));
            }
            outputs.push(RoutedOutput {
                output_relay,
                columns,
                acks: self.sidecar(),
            });
        }
        outputs
    }

    pub fn envelope(&mut self, output: bool) -> Envelope {
        if output {
            Envelope::Output {
                generated_arrow_ipc_batch: self.bytes(),
                outputs: self.outputs(),
            }
        } else {
            Envelope::Input {
                arrow_ipc_batch: self.bytes(),
                acks: self.sidecar(),
            }
        }
    }

    pub fn snapshot(&mut self) -> GuestSnapshot {
        GuestSnapshot {
            init_metadata: self.branch_init().encode(),
            application_state: self.bytes(),
        }
    }

    /// A state-tables declaration of up to four tables, each with its schema and change flags.
    pub fn state_tables_declaration(&mut self) -> StateTablesDeclaration {
        let count = self.entropy().count(4);
        let mut tables = Vec::with_capacity(count);
        for _ in 0..count {
            tables.push(StateTableDeclaration {
                schema: self.schema(),
                allows_delete: self.entropy().flag(),
                allows_update: self.entropy().flag(),
            });
        }
        StateTablesDeclaration { tables }
    }

    /// A bounded state-table scan request.
    pub fn state_scan_request(&mut self) -> StateScanRequest {
        let position = if self.entropy().flag() {
            Some(self.bytes())
        } else {
            None
        };
        let max_rows = u32::try_from(self.entropy().boundary_biased(0..=u64::from(u32::MAX)))
            .verified("the range ends at u32::MAX");
        StateScanRequest {
            table: self.arbitrary.name_text(),
            position,
            max_rows,
        }
    }

    /// A bounded state-table scan reply.
    pub fn state_scan_reply(&mut self) -> StateScanReply {
        let next_position = if self.entropy().flag() {
            Some(self.bytes())
        } else {
            None
        };
        StateScanReply {
            arrow_ipc_batch: self.bytes(),
            next_position,
        }
    }

    /// A guest state-table delete request.
    pub fn state_delete_request(&mut self) -> StateDeleteRequest {
        StateDeleteRequest {
            table: self.arbitrary.name_text(),
            arrow_ipc_batch: self.bytes(),
        }
    }

    /// A guest state-table update request.
    pub fn state_update_request(&mut self) -> StateUpdateRequest {
        StateUpdateRequest {
            table: self.arbitrary.name_text(),
            current_arrow_ipc_batch: self.bytes(),
            new_arrow_ipc_batch: self.bytes(),
        }
    }

    /// A guest state-table change reply.
    pub fn state_change_reply(&mut self) -> StateChangeReply {
        if self.entropy().flag() {
            StateChangeReply::Refused {
                reason: self.arbitrary.string(),
            }
        } else {
            StateChangeReply::Changed {
                rows_changed: self.entropy().any_u64(),
            }
        }
    }
}
