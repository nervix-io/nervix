//! Bounded parts of one producer submission's typed row outcomes.

use std::{iter::Peekable, num::NonZeroU32, vec::IntoIter};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClientProcessingFailure, ClientRowOutcome, ClientRowResult, ClientSubmissionRows,
    MAX_CLIENT_ROW_DETAIL_BYTES, SessionFrameBytes,
};

use crate::{
    SessionLimits,
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError},
    wire,
};

const ENTRIES_FIELD: &str = "SubmissionRowsPart.incomplete";
const INVALID_ENTRIES: &str = "consecutive results for distinct rows in order within the batch";

/// Space for the session frame, reply tables, and vector header before its row entries.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "session.fbs encodes a SubmissionRowsPart envelope within 256 bytes; the +                  maximum-size part test checks this bound"
    )
)]
const ENVELOPE_BYTES: usize = 256;
/// Space for the row table, vector offset, string length, terminator, and padding.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the FlatBuffers row outcome layout uses at most 64 bytes of overhead per +                  entry beside its diagnostic; the maximum-size part test checks this bound"
    )
)]
const ENTRY_OVERHEAD_BYTES: usize = 64;
const _: () = assert!(
    ENVELOPE_BYTES + ENTRY_OVERHEAD_BYTES + MAX_CLIENT_ROW_DETAIL_BYTES
        <= SessionFrameBytes::MINIMUM
);

/// Consecutive entries of one complete row outcome. The offset counts entries in the outcome,
/// while each entry's row is its position in the originally submitted batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmissionRowsPart {
    pub row_count: NonZeroU32,
    pub total_results: NonZeroU32,
    pub offset: u32,
    pub incomplete: Vec<ClientRowOutcome>,
}

impl SubmissionRowsPart {
    fn is_canonical(&self) -> bool {
        let Some(end) = u32::try_from(self.incomplete.len())
            .ok()
            .and_then(|entries| self.offset.checked_add(entries))
        else {
            return false;
        };
        end <= self.total_results.get()
            && self.total_results <= self.row_count
            && ClientRowOutcome::canonical_sequence(&self.incomplete, self.row_count)
    }

    pub(crate) fn encode_body(
        &self,
        encoder: &mut Encoder<'_>,
    ) -> Result<EncodedUnion<wire::ReplyBody>, Report<WireEncodeError>> {
        if !self.is_canonical() {
            return Err(Report::new(WireEncodeError::InvalidValue {
                field: ENTRIES_FIELD,
                kind: INVALID_ENTRIES,
            }));
        }
        let incomplete = encoder.table_vector(ENTRIES_FIELD, &self.incomplete, encode_row)?;
        let body = wire::SubmissionRowsPart::create(
            encoder.fbb(),
            &wire::SubmissionRowsPartArgs {
                row_count: self.row_count.get(),
                total_results: self.total_results.get(),
                offset: self.offset,
                incomplete: Some(incomplete),
            },
        );
        Ok(EncodedUnion::new(wire::ReplyBody::SubmissionRowsPart, body))
    }

    pub(crate) fn decode(
        decoder: Decoder<'_>,
        part: wire::SubmissionRowsPart<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        let row_count = NonZeroU32::new(part.row_count()).ok_or_else(|| {
            Report::new(WireDecodeError::ZeroValue {
                field: "SubmissionRowsPart.row_count",
            })
        })?;
        let total_results = NonZeroU32::new(part.total_results()).ok_or_else(|| {
            Report::new(WireDecodeError::ZeroValue {
                field: "SubmissionRowsPart.total_results",
            })
        })?;
        let incomplete = decoder.table_vector(ENTRIES_FIELD, part.incomplete(), |row| {
            decode_row(&decoder, row)
        })?;
        let decoded = Self {
            row_count,
            total_results,
            offset: part.offset(),
            incomplete,
        };
        if !decoded.is_canonical() {
            return Err(Report::new(WireDecodeError::InvalidValue {
                field: ENTRIES_FIELD,
                kind: INVALID_ENTRIES,
            }));
        }
        Ok(decoded)
    }
}

/// Offers a result only after the entire ordered sequence arrived. It never reserves entries
/// just because their count was announced.
pub struct SubmissionRowsAssembly {
    row_count: NonZeroU32,
    total_results: NonZeroU32,
    incomplete: Vec<ClientRowOutcome>,
}

impl SubmissionRowsAssembly {
    pub fn start(part: SubmissionRowsPart, max_rows: NonZeroU32) -> Result<Self, WireDecodeError> {
        if part.offset != 0 || part.row_count > max_rows || !part.is_canonical() {
            return Err(Self::invalid_sequence());
        }
        Ok(Self {
            row_count: part.row_count,
            total_results: part.total_results,
            incomplete: part.incomplete,
        })
    }

    pub fn append(&mut self, mut part: SubmissionRowsPart) -> Result<(), WireDecodeError> {
        if part.row_count != self.row_count
            || part.total_results != self.total_results
            || u32::try_from(self.incomplete.len()) != Ok(part.offset)
            || !part.is_canonical()
            || self
                .incomplete
                .last()
                .zip(part.incomplete.first())
                .is_none_or(|(previous, next)| previous.row >= next.row)
        {
            return Err(Self::invalid_sequence());
        }
        self.incomplete.append(&mut part.incomplete);
        Ok(())
    }

    pub fn is_complete(&self) -> bool {
        u32::try_from(self.incomplete.len()) == Ok(self.total_results.get())
    }

    pub fn finish(self) -> Option<ClientSubmissionRows> {
        self.is_complete().then_some(ClientSubmissionRows {
            row_count: self.row_count,
            incomplete: self.incomplete,
        })
    }

    fn invalid_sequence() -> WireDecodeError {
        WireDecodeError::InvalidValue {
            field: ENTRIES_FIELD,
            kind: "contiguous, ordered parts for a single submitted batch",
        }
    }
}

fn encode_row<'fbb>(
    row: &ClientRowOutcome,
    encoder: &mut Encoder<'fbb>,
) -> Result<flatbuffers::WIPOffset<wire::SubmissionRowOutcome<'fbb>>, Report<WireEncodeError>> {
    let (result, message) = match &row.result {
        ClientRowResult::Failed { failure, message } => {
            let result = match failure {
                ClientProcessingFailure::AckTimedOut => wire::SubmissionRowResult::AckTimedOut,
                ClientProcessingFailure::Rejected => wire::SubmissionRowResult::Rejected,
            };
            (result, message.as_str())
        }
        ClientRowResult::Interrupted => (wire::SubmissionRowResult::Interrupted, ""),
    };
    let message = encoder.text("SubmissionRowOutcome.message", message)?;
    Ok(wire::SubmissionRowOutcome::create(
        encoder.fbb(),
        &wire::SubmissionRowOutcomeArgs {
            row: row.row,
            result: Some(result),
            message: Some(message),
        },
    ))
}

fn decode_row(
    decoder: &Decoder<'_>,
    row: wire::SubmissionRowOutcome<'_>,
) -> Result<ClientRowOutcome, Report<WireDecodeError>> {
    let field = "SubmissionRowOutcome.result";
    let result = decoder.required(field, row.result())?;
    let message = decoder.text("SubmissionRowOutcome.message", row.message())?;
    let result = match result {
        wire::SubmissionRowResult::AckTimedOut => ClientRowResult::Failed {
            failure: ClientProcessingFailure::AckTimedOut,
            message,
        },
        wire::SubmissionRowResult::Rejected => ClientRowResult::Failed {
            failure: ClientProcessingFailure::Rejected,
            message,
        },
        wire::SubmissionRowResult::Interrupted if message.is_empty() => {
            ClientRowResult::Interrupted
        }
        wire::SubmissionRowResult::Interrupted => {
            return Err(Report::new(WireDecodeError::InvalidValue {
                field: "SubmissionRowOutcome.message",
                kind: "empty description for an interrupted row",
            }));
        }
        value => {
            return Err(Report::new(WireDecodeError::UnknownEnumValue {
                field,
                value: value.0,
            }));
        }
    };
    Ok(ClientRowOutcome {
        row: row.row(),
        result,
    })
}

/// Splits a complete outcome into typed parts. Each part fits one frame and its collection and
/// string limits. Moving the existing entries avoids copying the batch's diagnostics.
pub struct SubmissionRowsParts {
    row_count: NonZeroU32,
    total_results: NonZeroU32,
    offset: u32,
    rows: Peekable<IntoIter<ClientRowOutcome>>,
    limits: SessionLimits,
}

impl SubmissionRowsParts {
    pub fn new(
        rows: ClientSubmissionRows,
        limits: SessionLimits,
    ) -> Result<Self, Report<WireEncodeError>> {
        if !rows.is_canonical() {
            return Err(Report::new(WireEncodeError::InvalidValue {
                field: ENTRIES_FIELD,
                kind: INVALID_ENTRIES,
            }));
        }
        let count =
            u32::try_from(rows.incomplete.len()).assured("the row count bounds the entries");
        Ok(Self {
            row_count: rows.row_count,
            total_results: NonZeroU32::new(count).assured("a row outcome has at least one entry"),
            offset: 0,
            rows: rows.incomplete.into_iter().peekable(),
            limits,
        })
    }
}

impl Iterator for SubmissionRowsParts {
    type Item = SubmissionRowsPart;

    fn next(&mut self) -> Option<Self::Item> {
        self.rows.peek()?;
        let mut incomplete = Vec::new();
        let mut remaining = self.limits.frame_bytes() - ENVELOPE_BYTES;
        while incomplete.len() < self.limits.collection_entries() {
            let Some(row) = self.rows.peek() else { break };
            let message_bytes = match &row.result {
                ClientRowResult::Failed { message, .. } => {
                    message.len().min(self.limits.string_bytes())
                }
                ClientRowResult::Interrupted => 0,
            };
            let Some(after) = remaining.checked_sub(ENTRY_OVERHEAD_BYTES + message_bytes) else {
                break;
            };
            remaining = after;
            let mut row = self
                .rows
                .next()
                .assured("the part just inspected this entry");
            if let ClientRowResult::Failed { message, .. } = &mut row.result {
                let mut end = message_bytes;
                while !message.is_char_boundary(end) {
                    end -= 1;
                }
                message.truncate(end);
            }
            incomplete.push(row);
        }
        let offset = self.offset;
        self.offset += u32::try_from(incomplete.len()).assured("the row count bounds the entries");
        Some(SubmissionRowsPart {
            row_count: self.row_count,
            total_results: self.total_results,
            offset,
            incomplete,
        })
    }
}
