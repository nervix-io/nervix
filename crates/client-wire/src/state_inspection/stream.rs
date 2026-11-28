//! Independently readable records of a WASM state inspection.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The typed wire bodies and JSON Lines projection of streamed WASM state.
//! - **Depends on.** The state inspection vocabulary, session bounds and existing facts codec.
//! - **Must not know.** State owners, scheduling, guest execution or request lifetimes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the declared wire boundary")
)]

use std::fmt::Write as _;

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    DomainNodeRef, ModelKind, Unit, WasmBranchStateInspection, WasmStateInspectionFormat,
};

use super::{
    StateInspection, StateInspectionCounts, StateInspectionPage, StateInspectionResult,
    StateInspectionUnit, WasmStateBinding,
    codec::{decode_counts, encode_counts},
    wasm::{
        BindingJson, EntryJson, decode_binding, decode_entry, decode_unit, encode_binding,
        encode_entry, encode_unit,
    },
};
use crate::{
    CommandOutcome, ServerFrame, SessionLimits, VerifiedFrame,
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_enum},
    common::{decode_node_ref, encode_node_ref},
    execution_unit::{decode_placement_unit, encode_placement_unit},
    wire,
};

wire_enum!(ALL_WASM_INSPECTION_FORMATS: WasmStateInspectionFormat => wire::WasmInspectionFormat {
    Text, Jsonl,
});

/// A complete, non-terminal part of one command reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WasmStateRecord {
    Started {
        entity: DomainNodeRef,
        binding: WasmStateBinding,
        unit_count: u64,
        statement: u64,
        format: WasmStateInspectionFormat,
    },
    Unit(Box<StateInspectionUnit>),
    Branch {
        unit: Unit,
        entry: Box<WasmBranchStateInspection>,
        continuation: String,
    },
    Completed {
        counts: StateInspectionCounts,
        continuation: Option<String>,
    },
}

impl WasmStateRecord {
    /// An independently parseable JSON document. The writer adds its line ending.
    pub fn json_line(&self) -> String {
        let value = match self {
            Self::Started {
                entity,
                binding,
                unit_count,
                statement,
                format: _,
            } => serde_json::json!({
                "type": "read",
                "statement": statement,
                "entity": {
                    "domain": entity.domain,
                    "kind": entity.node.kind,
                    "name": entity.node.identifier,
                },
                "wasm_binding": BindingJson(binding),
                "unit_count": unit_count,
            }),
            Self::Unit(unit) => serde_json::json!({ "type": "unit", "unit": unit }),
            Self::Branch {
                unit,
                entry,
                continuation,
            } => serde_json::json!({
                "type": "branch",
                "unit": unit,
                "entry": EntryJson(entry),
                "continuation": continuation,
            }),
            Self::Completed {
                counts,
                continuation,
            } => serde_json::json!({
                "type": "complete",
                "counts": counts,
                "continuation": continuation,
            }),
        };
        serde_json::to_string(&value).assured("the state record consists of JSON values")
    }

    pub(crate) fn encode_body(
        &self,
        encoder: &mut Encoder<'_>,
    ) -> Result<EncodedUnion<wire::ReplyBody>, Report<WireEncodeError>> {
        use wire::WasmStateRecordBody as Body;
        let body = match self {
            Self::Started {
                entity,
                binding,
                unit_count,
                statement,
                format,
            } => {
                let domain =
                    encoder.text("DomainNodeInspectionEntity.domain", entity.domain.as_str())?;
                let node = encode_node_ref(encoder, &entity.node)?;
                let entity = wire::DomainNodeInspectionEntity::create(
                    encoder.fbb(),
                    &wire::DomainNodeInspectionEntityArgs {
                        domain: Some(domain),
                        node: Some(node),
                    },
                );
                let binding = encode_binding(binding, encoder)?;
                EncodedUnion::new(
                    Body::WasmStateReadStarted,
                    wire::WasmStateReadStarted::create(
                        encoder.fbb(),
                        &wire::WasmStateReadStartedArgs {
                            entity: Some(entity),
                            binding: Some(binding),
                            unit_count: *unit_count,
                            statement: *statement,
                            format: Some(wire::WasmInspectionFormat::from(*format)),
                        },
                    ),
                )
            }
            Self::Unit(unit) => {
                if !unit.sections.is_empty() {
                    return Err(Report::new(WireEncodeError::InvalidValue {
                        field: "WasmStateUnitRecord.unit",
                        kind: "a unit without row sections",
                    }));
                }
                let state = unit
                    .wasm
                    .as_ref()
                    .filter(|state| state.branches.is_empty())
                    .ok_or_else(|| {
                        Report::new(WireEncodeError::InvalidValue {
                            field: "WasmStateUnitRecord.state",
                            kind: "WASM unit facts without branch entries",
                        })
                    })?;
                let state = encode_unit(state, encoder)?;
                let unit = unit.encode(encoder)?;
                EncodedUnion::new(
                    Body::WasmStateUnitRecord,
                    wire::WasmStateUnitRecord::create(
                        encoder.fbb(),
                        &wire::WasmStateUnitRecordArgs {
                            unit: Some(unit),
                            state: Some(state),
                        },
                    ),
                )
            }
            Self::Branch {
                unit,
                entry,
                continuation,
            } => {
                let unit = encode_placement_unit(encoder, *unit);
                let entry = encode_entry(entry, encoder)?;
                let continuation =
                    encoder.text("WasmStateBranchRecord.continuation", continuation)?;
                EncodedUnion::new(
                    Body::WasmStateBranchRecord,
                    wire::WasmStateBranchRecord::create(
                        encoder.fbb(),
                        &wire::WasmStateBranchRecordArgs {
                            unit_type: unit.discriminant,
                            unit: Some(unit.value),
                            entry: Some(entry),
                            continuation: Some(continuation),
                        },
                    ),
                )
            }
            Self::Completed {
                counts,
                continuation,
            } => {
                let counts = encode_counts(counts, encoder);
                let continuation = continuation
                    .as_deref()
                    .map(|cursor| encoder.text("WasmStateReadCompleted.continuation", cursor))
                    .transpose()?;
                EncodedUnion::new(
                    Body::WasmStateReadCompleted,
                    wire::WasmStateReadCompleted::create(
                        encoder.fbb(),
                        &wire::WasmStateReadCompletedArgs {
                            counts: Some(counts),
                            continuation,
                        },
                    ),
                )
            }
        };
        let record = wire::WasmStateRecord::create(
            encoder.fbb(),
            &wire::WasmStateRecordArgs {
                body_type: body.discriminant,
                body: Some(body.value),
            },
        );
        Ok(EncodedUnion::new(wire::ReplyBody::WasmStateRecord, record))
    }

    pub(crate) fn decode(
        frame: &VerifiedFrame<ServerFrame>,
        decoder: Decoder<'_>,
        record: wire::WasmStateRecord<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        use wire::WasmStateRecordBody as Body;
        let record = match record.body_type() {
            Body::WasmStateReadStarted => {
                let start = record
                    .body_as_wasm_state_read_started()
                    .assured("verified start");
                let entity = start.entity();
                let domain = decoder.name("DomainNodeInspectionEntity.domain", entity.domain())?;
                let node = decode_node_ref(decoder, entity.node())?;
                if node.kind != ModelKind::WasmProcessor {
                    return Err(invalid_record(
                        "WasmStateReadStarted.entity",
                        "a WASM processor",
                    ));
                }
                let format =
                    decoder.required_enumeration("WasmStateReadStarted.format", start.format())?;
                Self::Started {
                    entity: DomainNodeRef::new(domain, node),
                    binding: decode_binding(decoder, start.binding())?,
                    unit_count: start.unit_count(),
                    statement: start.statement(),
                    format,
                }
            }
            Body::WasmStateUnitRecord => {
                let header = record
                    .body_as_wasm_state_unit_record()
                    .assured("verified unit");
                let mut unit = StateInspectionUnit::decode(
                    decoder,
                    header.unit(),
                    frame.bytes(),
                    frame.limits(),
                )?;
                if !unit.sections.is_empty() {
                    return Err(invalid_record(
                        "WasmStateUnitRecord.unit",
                        "a unit without row sections",
                    ));
                }
                unit.wasm = Some(decode_unit(decoder, header.state())?);
                Self::Unit(Box::new(unit))
            }
            Body::WasmStateBranchRecord => {
                let branch = record
                    .body_as_wasm_state_branch_record()
                    .assured("verified branch");
                let unit = decode_placement_unit(
                    decoder,
                    branch.unit_type(),
                    branch.unit_as_partition_unit(),
                    branch.unit_as_instance_unit(),
                    "WasmStateBranchRecord.unit",
                )?;
                let entry = decode_entry(decoder, branch.entry())?;
                Self::Branch {
                    unit,
                    entry: Box::new(entry),
                    continuation: decoder
                        .text("WasmStateBranchRecord.continuation", branch.continuation())?,
                }
            }
            Body::WasmStateReadCompleted => {
                let completed = record
                    .body_as_wasm_state_read_completed()
                    .assured("verified completion");
                Self::Completed {
                    counts: decode_counts(completed.counts()),
                    continuation: completed
                        .continuation()
                        .map(|cursor| decoder.text("WasmStateReadCompleted.continuation", cursor))
                        .transpose()?,
                }
            }
            unknown => return Err(decoder.unknown_union("WasmStateRecord.body", unknown.0)),
        };
        Ok(record)
    }
}

fn invalid_record(field: &'static str, kind: &'static str) -> Report<WireDecodeError> {
    Report::new(WireDecodeError::InvalidValue { field, kind })
}

/// The ordinary command API explicitly asks for a complete value. It folds the wire records into
/// that value at the caller, within the same bounds as the command's reply. Consumers that write
/// records as they arrive have no need for this buffer.
#[derive(Default)]
pub struct BufferedWasmStateRead {
    read: Option<BufferedRead>,
    finished: Vec<(usize, String)>,
    presentation_bytes: usize,
}

struct BufferedRead {
    entity: DomainNodeRef,
    format: WasmStateInspectionFormat,
    statement: usize,
    message: String,
    page: StateInspectionPage,
    complete: bool,
    branch_bytes: usize,
    branches: usize,
}

impl BufferedWasmStateRead {
    pub fn push(
        &mut self,
        record: WasmStateRecord,
        limits: &SessionLimits,
    ) -> Result<(), Report<WireDecodeError>> {
        if let WasmStateRecord::Started {
            entity,
            binding,
            unit_count,
            statement,
            format,
        } = &record
        {
            self.finish_previous(limits)?;
            let statement = usize::try_from(*statement)
                .ok()
                .filter(|statement| *statement < limits.collection_entries())
                .ok_or_else(|| {
                    invalid_record("WasmStateRecord.statement", "a bounded statement index")
                })?;
            if self
                .finished
                .last()
                .is_some_and(|(previous, _)| *previous >= statement)
            {
                return Err(invalid_record(
                    "WasmStateRecord.statement",
                    "reads in statement order",
                ));
            }
            if u64::try_from(limits.collection_entries()).is_ok_and(|bound| unit_count > &bound) {
                return Err(invalid_record(
                    "WasmStateRecord.unit_count",
                    "a bounded unit count",
                ));
            }
            self.read = Some(BufferedRead {
                entity: entity.clone(),
                format: *format,
                statement,
                message: String::new(),
                page: StateInspectionPage {
                    counts: StateInspectionCounts::default(),
                    unit_count: *unit_count,
                    units: Vec::new(),
                    continuation: None,
                    wasm_binding: Some(binding.clone()),
                },
                complete: false,
                branch_bytes: 0,
                branches: 0,
            });
        }
        let read = self
            .read
            .as_mut()
            .ok_or_else(|| invalid_record("WasmStateRecord", "a started read"))?;
        if read.complete {
            return Err(invalid_record(
                "WasmStateRecord",
                "records before the read completed",
            ));
        }
        if read.format == WasmStateInspectionFormat::Jsonl {
            let line = record.json_line();
            self.presentation_bytes =
                checked_presentation_size(self.presentation_bytes, line.len(), limits)?;
            writeln!(read.message, "{line}").assured("writing to a string cannot fail");
        }
        match record {
            WasmStateRecord::Started { .. } => {}
            WasmStateRecord::Unit(unit) => read.unit(*unit)?,
            WasmStateRecord::Branch { unit, entry, .. } => read.branch(unit, *entry, limits)?,
            WasmStateRecord::Completed {
                counts,
                continuation,
            } => read.complete(counts, continuation)?,
        }
        Ok(())
    }

    fn finish_previous(&mut self, limits: &SessionLimits) -> Result<(), Report<WireDecodeError>> {
        if let Some(read) = self.read.take() {
            if !read.complete {
                return Err(invalid_record(
                    "WasmStateRecord",
                    "one ordered read at a time",
                ));
            }
            let statement = read.statement;
            let is_text = read.format == WasmStateInspectionFormat::Text;
            let (_, message) = read.outcome("")?;
            if is_text {
                self.presentation_bytes =
                    checked_presentation_size(self.presentation_bytes, message.len(), limits)?;
            }
            self.finished.push((statement, message));
        }
        Ok(())
    }

    /// Finishes the command with the records it actually received. The terminal refusal remains
    /// typed even when a reader received an independently usable prefix before it.
    pub fn finish(mut self, outcome: &mut CommandOutcome) -> Result<(), Report<WireDecodeError>> {
        let Some(read) = self.read.take() else {
            return Ok(());
        };
        if outcome.statements.is_empty() {
            if !self.finished.is_empty()
                || read.statement != 0
                || (!read.complete && outcome.state.is_none())
            {
                return Err(invalid_record(
                    "WasmStateRecord",
                    "one read and its terminal result",
                ));
            }
            let (state, message) = read.outcome(&outcome.message)?;
            if let Some(state) = state {
                outcome.state = Some(Box::new(state));
            }
            outcome.message = message;
            return Ok(());
        }
        let statement = read.statement;
        let terminal = outcome.statements.get(statement).ok_or_else(|| {
            invalid_record("WasmStateRecord.statement", "a statement of this command")
        })?;
        let (_, message) = read.outcome(&terminal.message)?;
        self.finished.push((statement, message));
        for (statement, message) in self.finished {
            let slot = outcome.statements.get_mut(statement).ok_or_else(|| {
                invalid_record("WasmStateRecord.statement", "a statement of this command")
            })?;
            slot.message = message;
        }
        outcome.message = outcome
            .statements
            .iter()
            .map(|statement| statement.message.as_str())
            .filter(|message| !message.is_empty())
            .collect::<Vec<_>>()
            .join("\n");
        Ok(())
    }
}

fn checked_presentation_size(
    present: usize,
    next: usize,
    limits: &SessionLimits,
) -> Result<usize, Report<WireDecodeError>> {
    present
        .checked_add(next)
        .and_then(|bytes| bytes.checked_add(1))
        .filter(|bytes| *bytes <= limits.transfer_bytes())
        .ok_or_else(|| invalid_record("WasmStateRecord", "a bounded command presentation"))
}

impl BufferedRead {
    fn unit(&mut self, unit: StateInspectionUnit) -> Result<(), Report<WireDecodeError>> {
        let seen = u64::try_from(self.page.units.len()).assured("memory sizes fit u64");
        if seen >= self.page.unit_count
            || self
                .page
                .units
                .last()
                .is_some_and(|previous| previous.unit >= unit.unit)
        {
            return Err(invalid_record(
                "WasmStateRecord.unit",
                "ordered units in the reported count",
            ));
        }
        self.page.units.push(unit);
        Ok(())
    }

    fn branch(
        &mut self,
        unit: Unit,
        entry: WasmBranchStateInspection,
        limits: &SessionLimits,
    ) -> Result<(), Report<WireDecodeError>> {
        let state = self
            .page
            .units
            .last_mut()
            .filter(|header| header.unit == unit)
            .and_then(|header| header.wasm.as_mut())
            .ok_or_else(|| {
                invalid_record("WasmStateRecord.branch", "a branch of the current unit")
            })?;
        if state.branches.len() >= state.entries
            || self.branches >= limits.collection_entries()
            || state
                .branches
                .last()
                .is_some_and(|previous| previous.key() >= entry.key())
        {
            return Err(invalid_record(
                "WasmStateRecord.branch",
                "ordered branches within the reply bound",
            ));
        }
        let bytes = super::wasm::encoded_wasm_branch_entry_bytes(&entry, limits)
            .map_err(|_| invalid_record("WasmStateRecord.branch", "a bounded branch record"))?;
        self.branch_bytes = self
            .branch_bytes
            .checked_add(bytes)
            .filter(|bytes| *bytes <= limits.transfer_bytes())
            .ok_or_else(|| invalid_record("WasmStateRecord.branch", "a bounded command reply"))?;
        self.branches = self
            .branches
            .checked_add(1)
            .assured("the branch limit is checked above");
        state.branches.push(entry);
        Ok(())
    }

    fn complete(
        &mut self,
        counts: StateInspectionCounts,
        continuation: Option<String>,
    ) -> Result<(), Report<WireDecodeError>> {
        let unit_count = u64::try_from(self.page.units.len()).assured("memory sizes fit u64");
        let branches = self
            .page
            .units
            .iter()
            .try_fold(0u64, |total, unit| total.checked_add(unit.counts.branches));
        if unit_count != self.page.unit_count
            || branches != Some(counts.branches)
            || counts.rows != 0
            || counts.bytes != 0
        {
            return Err(invalid_record(
                "WasmStateRecord.counts",
                "complete counts of the reported units",
            ));
        }
        self.complete = true;
        self.page.counts = counts;
        self.page.continuation = continuation;
        Ok(())
    }

    fn outcome(
        mut self,
        refusal: &str,
    ) -> Result<(Option<StateInspection>, String), Report<WireDecodeError>> {
        if self.complete {
            let state = StateInspection {
                entity: self.entity.into(),
                result: StateInspectionResult::Page(self.page),
            };
            if self.format == WasmStateInspectionFormat::Text {
                self.message = state.display_text()?;
            }
            return Ok((Some(state), self.message));
        }
        if self.format == WasmStateInspectionFormat::Text {
            for state in self.page.units.iter().filter_map(|unit| unit.wasm.as_ref()) {
                for line in super::wasm::entry_lines(state) {
                    writeln!(self.message, "{line}").assured("writing to a string cannot fail");
                }
            }
        }
        self.message.push_str(refusal);
        Ok((None, self.message))
    }
}
