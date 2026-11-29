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
    DomainNodeRef, ModelKind, Unit, WasmBranchStateInspection, WasmStateEntryKey,
    WasmStateInspectionFormat,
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
    CommandOutcome, ServerFrame, SessionLimits, StatementDisposition, VerifiedFrame,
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
                let state = match &unit.wasm {
                    Some(state) if state.branches.is_empty() => state,
                    _ => {
                        return Err(Report::new(WireEncodeError::InvalidValue {
                            field: "WasmStateUnitRecord.state",
                            kind: "WASM unit facts without branch entries",
                        }));
                    }
                };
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

/// Checks the order and counts of a command's WASM state records without retaining any records.
#[derive(Default)]
pub struct WasmStateReadSequence(Option<ReadSequence>);

struct ReadSequence {
    statement: usize,
    format: WasmStateInspectionFormat,
    units: u64,
    seen_units: u64,
    total_branches: u64,
    returned_branches: usize,
    current_unit: Option<UnitSequence>,
    complete: bool,
}

struct UnitSequence {
    unit: Unit,
    entries_left: usize,
    last: Option<WasmStateEntryKey>,
}

impl WasmStateReadSequence {
    /// Checks one record and returns the presentation of the statement it belongs to.
    pub fn accept(
        &mut self,
        record: &WasmStateRecord,
        limits: &SessionLimits,
    ) -> Result<WasmStateInspectionFormat, Report<WireDecodeError>> {
        if let WasmStateRecord::Started {
            statement,
            unit_count,
            format,
            ..
        } = record
        {
            let statement = match usize::try_from(*statement) {
                Ok(statement) if statement < limits.collection_entries() => statement,
                _ => {
                    return Err(invalid_record(
                        "WasmStateRecord.statement",
                        "a bounded statement index",
                    ));
                }
            };
            if self
                .0
                .as_ref()
                .is_some_and(|read| !read.complete || read.statement >= statement)
            {
                return Err(invalid_record(
                    "WasmStateRecord.statement",
                    "one complete read at a time in statement order",
                ));
            }
            if !usize::try_from(*unit_count).is_ok_and(|count| count <= limits.collection_entries())
            {
                return Err(invalid_record(
                    "WasmStateRecord.unit_count",
                    "a bounded unit count",
                ));
            }
            self.0 = Some(ReadSequence {
                statement,
                format: *format,
                units: *unit_count,
                seen_units: 0,
                total_branches: 0,
                returned_branches: 0,
                current_unit: None,
                complete: false,
            });
            return Ok(*format);
        }
        let read = match &mut self.0 {
            Some(read) if !read.complete => read,
            _ => return Err(invalid_record("WasmStateRecord", "an unfinished read")),
        };
        match record {
            WasmStateRecord::Started { .. } => {}
            WasmStateRecord::Unit(unit) => read.unit(unit)?,
            WasmStateRecord::Branch { unit, entry, .. } => {
                read.branch(*unit, entry.key(), limits)?
            }
            WasmStateRecord::Completed { counts, .. } => read.complete(*counts)?,
        }
        Ok(read.format)
    }

    /// The last statement must either complete its records or end with a refusal.
    pub fn finish(self, outcome: &CommandOutcome) -> Result<(), Report<WireDecodeError>> {
        let Some(read) = self.0 else {
            return Ok(());
        };
        let terminal_matches = if outcome.statements.is_empty() {
            read.statement == 0
                && (read.complete
                    || outcome.state.as_ref().is_some_and(|state| {
                        matches!(state.result, StateInspectionResult::Rejected(_))
                    }))
        } else {
            outcome
                .statements
                .get(read.statement)
                .is_some_and(|statement| {
                    read.complete || matches!(statement.disposition, StatementDisposition::Failed)
                })
        };
        if !terminal_matches {
            return Err(invalid_record(
                "WasmStateRecord.statement",
                "a read and its terminal result",
            ));
        }
        Ok(())
    }
}

impl ReadSequence {
    fn unit(&mut self, unit: &StateInspectionUnit) -> Result<(), Report<WireDecodeError>> {
        let state = unit
            .wasm
            .as_ref()
            .ok_or_else(|| invalid_record("WasmStateRecord.unit", "WASM unit facts"))?;
        if self.seen_units >= self.units
            || self
                .current_unit
                .as_ref()
                .is_some_and(|prior| prior.unit >= unit.unit)
        {
            return Err(invalid_record(
                "WasmStateRecord.unit",
                "ordered units in the reported count",
            ));
        }
        self.total_branches = self
            .total_branches
            .checked_add(unit.counts.branches)
            .ok_or_else(|| {
                invalid_record("WasmStateRecord.unit", "a representable branch count")
            })?;
        self.seen_units += 1;
        self.current_unit = Some(UnitSequence {
            unit: unit.unit,
            entries_left: state.entries,
            last: None,
        });
        Ok(())
    }

    fn branch(
        &mut self,
        unit: Unit,
        key: WasmStateEntryKey,
        limits: &SessionLimits,
    ) -> Result<(), Report<WireDecodeError>> {
        let current = match &mut self.current_unit {
            Some(current) if current.unit == unit => current,
            _ => {
                return Err(invalid_record(
                    "WasmStateRecord.branch",
                    "a branch of the current unit",
                ));
            }
        };
        if current.entries_left == 0
            || self.returned_branches >= limits.collection_entries()
            || current.last.is_some_and(|last| last >= key)
        {
            return Err(invalid_record(
                "WasmStateRecord.branch",
                "ordered branches within the reply bound",
            ));
        }
        current.entries_left -= 1;
        current.last = Some(key);
        self.returned_branches += 1;
        Ok(())
    }

    fn complete(&mut self, counts: StateInspectionCounts) -> Result<(), Report<WireDecodeError>> {
        if self.seen_units != self.units
            || self.total_branches != counts.branches
            || counts.rows != 0
            || counts.bytes != 0
        {
            return Err(invalid_record(
                "WasmStateRecord.counts",
                "complete counts of the reported units",
            ));
        }
        self.complete = true;
        Ok(())
    }
}

/// The ordinary command API explicitly asks for a complete value. It folds the wire records into
/// that value at the caller, within the same bounds as the command's reply. Consumers that write
/// records as they arrive have no need for this buffer.
#[derive(Default)]
pub struct BufferedWasmStateRead {
    sequence: WasmStateReadSequence,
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
}

impl BufferedWasmStateRead {
    pub fn push(
        &mut self,
        record: WasmStateRecord,
        limits: &SessionLimits,
    ) -> Result<(), Report<WireDecodeError>> {
        self.sequence.accept(&record, limits)?;
        if let WasmStateRecord::Started {
            entity,
            binding,
            unit_count,
            statement,
            format,
        } = &record
        {
            self.finish_previous(limits)?;
            self.read = Some(BufferedRead {
                entity: entity.clone(),
                format: *format,
                statement: usize::try_from(*statement)
                    .assured("the sequence checked the statement index"),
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
            });
        }
        let read = self
            .read
            .as_mut()
            .assured("the sequence checked that a read has started");
        if read.format == WasmStateInspectionFormat::Jsonl {
            let line = record.json_line();
            self.presentation_bytes =
                checked_presentation_size(self.presentation_bytes, line.len(), limits)?;
            writeln!(read.message, "{line}").assured("writing to a string cannot fail");
        }
        match record {
            WasmStateRecord::Started { .. } => {}
            WasmStateRecord::Unit(unit) => read.page.units.push(*unit),
            WasmStateRecord::Branch { entry, .. } => read.branch(*entry, limits)?,
            WasmStateRecord::Completed {
                counts,
                continuation,
            } => {
                read.complete = true;
                read.page.counts = counts;
                read.page.continuation = continuation;
            }
        }
        Ok(())
    }

    fn finish_previous(&mut self, limits: &SessionLimits) -> Result<(), Report<WireDecodeError>> {
        if let Some(read) = self.read.take() {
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
        self.sequence.finish(outcome)?;
        let Some(read) = self.read.take() else {
            return Ok(());
        };
        if outcome.statements.is_empty() {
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
    match present.checked_add(next) {
        Some(bytes) if bytes < limits.transfer_bytes() => Ok(bytes + 1),
        _ => Err(invalid_record(
            "WasmStateRecord",
            "a bounded command presentation",
        )),
    }
}

impl BufferedRead {
    fn branch(
        &mut self,
        entry: WasmBranchStateInspection,
        limits: &SessionLimits,
    ) -> Result<(), Report<WireDecodeError>> {
        let state = self
            .page
            .units
            .last_mut()
            .and_then(|header| header.wasm.as_mut())
            .assured("the sequence checked that the branch belongs to the current WASM unit");
        let bytes =
            super::wasm::encoded_wasm_branch_entry_bytes(&entry, limits).map_err(|error| {
                error.change_context(WireDecodeError::InvalidValue {
                    field: "WasmStateRecord.branch",
                    kind: "a bounded branch record",
                })
            })?;
        self.branch_bytes = match self.branch_bytes.checked_add(bytes) {
            Some(total) if total <= limits.transfer_bytes() => total,
            _ => {
                return Err(invalid_record(
                    "WasmStateRecord.branch",
                    "a bounded command reply",
                ));
            }
        };
        state.branches.push(entry);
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
