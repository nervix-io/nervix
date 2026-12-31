//! The bounded producer row outcomes one owning node forwards to a serving node.

use std::{mem::size_of, num::NonZeroU32};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClientProcessingFailure, ClientRowOutcome, ClientRowResult, ClientSubmissionRows, DurationValue,
};
use rkyv::{Archive, Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Deserialize, Serialize)]
enum RowResult {
    AckTimedOut,
    Rejected,
    Interrupted,
    Throttled { retry_after_nanos: i64 },
    NotTaken,
}

/// A row travels as its index and a typed cause. The cause determines the same bounded message on
/// both nodes. The format needs no unbounded per-row allocation in a link frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Deserialize, Serialize)]
struct Row {
    index: u32,
    result: RowResult,
}

/// One contiguous part of an outcome, which may exceed the bound on a link's frames.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Deserialize, Serialize)]
pub struct ForwardedProducerRowsPart {
    row_count: NonZeroU32,
    total: NonZeroU32,
    offset: u32,
    first: Row,
    rest: Vec<Row>,
}

impl ForwardedProducerRowsPart {
    /// The frame itself holds the first entry. `extra_payload_bytes` bounds the rest of the rows
    /// beside the link's envelope.
    pub fn split(
        rows: ClientSubmissionRows,
        extra_payload_bytes: u64,
    ) -> impl Iterator<Item = Self> {
        let row_count = rows.row_count;
        let count =
            u32::try_from(rows.incomplete.len()).assured("the row count bounds the result count");
        let total =
            NonZeroU32::new(count).assured("the producer forwards at least one row outcome");
        let entry_bytes =
            u64::try_from(size_of::<ArchivedRow>()).assured("the frame entry size fits u64");
        let extra_rows = (extra_payload_bytes / entry_bytes).min(u64::from(count));
        let extra_rows = usize::try_from(extra_rows).assured("a recorded result count fits usize");
        let mut remaining = rows.incomplete.into_iter().map(|entry| Row {
            index: entry.row,
            result: match entry.result {
                ClientRowResult::Interrupted => RowResult::Interrupted,
                ClientRowResult::Failed {
                    failure: ClientProcessingFailure::AckTimedOut,
                    ..
                } => RowResult::AckTimedOut,
                ClientRowResult::Failed {
                    failure: ClientProcessingFailure::Rejected,
                    ..
                } => RowResult::Rejected,
                ClientRowResult::Throttled { retry_after } => RowResult::Throttled {
                    retry_after_nanos: retry_after.nanoseconds(),
                },
                ClientRowResult::NotTaken => RowResult::NotTaken,
            },
        });
        let mut offset = 0;
        std::iter::from_fn(move || {
            let part = Self {
                row_count,
                total,
                offset,
                first: remaining.next()?,
                rest: remaining.by_ref().take(extra_rows).collect(),
            };
            offset +=
                1 + u32::try_from(part.rest.len()).assured("the row count bounds a result part");
            Some(part)
        })
    }
}

/// The row table assembled by a serving node. A dropped link drops the incomplete table.
pub struct ForwardedProducerRows {
    row_count: NonZeroU32,
    total: NonZeroU32,
    entries: Vec<ClientRowOutcome>,
}

impl ForwardedProducerRows {
    pub fn start(part: ForwardedProducerRowsPart, max_rows: NonZeroU32) -> Option<Self> {
        if part.row_count > max_rows || part.total > part.row_count {
            return None;
        }
        let mut rows = Self {
            row_count: part.row_count,
            total: part.total,
            entries: Vec::new(),
        };
        rows.append(part).then_some(rows)
    }

    /// Accepts only contiguous parts that agree with the count and order already received.
    pub fn append(&mut self, part: ForwardedProducerRowsPart) -> bool {
        let Ok(extra_rows) = u32::try_from(part.rest.len()) else {
            return false;
        };
        let last = part.offset.checked_add(extra_rows);
        let Some(end) = last.and_then(|last| last.checked_add(1)) else {
            return false;
        };
        if part.row_count != self.row_count
            || part.total != self.total
            || u32::try_from(self.entries.len()) != Ok(part.offset)
            || end > self.total.get()
            || part.rest.last().unwrap_or(&part.first).index >= self.row_count.get()
            || part
                .rest
                .first()
                .is_some_and(|next| part.first.index >= next.index)
            || !part
                .rest
                .windows(2)
                .all(|pair| pair[0].index < pair[1].index)
            || self
                .entries
                .last()
                .is_some_and(|last| last.row >= part.first.index)
            || std::iter::once(part.first)
                .chain(part.rest.iter().copied())
                .any(|entry| {
                    matches!(
                        entry.result,
                        RowResult::Throttled { retry_after_nanos } if retry_after_nanos < 0
                    )
                })
        {
            return false;
        }
        self.entries
            .extend(
                std::iter::once(part.first)
                    .chain(part.rest)
                    .map(|entry| ClientRowOutcome {
                        row: entry.index,
                        result: match entry.result {
                            RowResult::AckTimedOut => {
                                ClientRowResult::failed(ClientProcessingFailure::AckTimedOut)
                            }
                            RowResult::Rejected => {
                                ClientRowResult::failed(ClientProcessingFailure::Rejected)
                            }
                            RowResult::Interrupted => ClientRowResult::Interrupted,
                            RowResult::Throttled { retry_after_nanos } => {
                                ClientRowResult::Throttled {
                                    retry_after: DurationValue::from_nanoseconds(retry_after_nanos),
                                }
                            }
                            RowResult::NotTaken => ClientRowResult::NotTaken,
                        },
                    }),
            );
        true
    }

    pub fn is_complete(&self) -> bool {
        u32::try_from(self.entries.len()) == Ok(self.total.get())
    }

    pub fn finish(self) -> Option<ClientSubmissionRows> {
        self.is_complete().then_some(ClientSubmissionRows {
            row_count: self.row_count,
            incomplete: self.entries,
        })
    }
}
