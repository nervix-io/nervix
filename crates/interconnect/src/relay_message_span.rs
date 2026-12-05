//! Message identity shared by the routed copies of a relay batch.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The origin and position of relay messages, and the union of their ranges.
//! - **Depends on.** The node-to-node wire codec.
//! - **Must not know.** How the runtime admits, delivers or destroys a batch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns relay message identity on the node-to-node wire"
    )
)]

use rkyv::{Archive, Deserialize, Serialize};

/// The first message in a batch or fragment. A relay origin assigns contiguous positions once
/// per admitted batch. Destinations keep the original positions when they receive or slice it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Archive, Serialize, Deserialize)]
pub struct RelayMessagePosition {
    origin: [u8; 16],
    index: u64,
}

impl RelayMessagePosition {
    pub const fn new(origin: [u8; 16], index: u64) -> Self {
        Self { origin, index }
    }

    pub fn offset(self, rows: u64) -> Option<Self> {
        let index = self.index.checked_add(rows)?;
        Some(Self::new(self.origin, index))
    }

    pub fn span(self, rows: u64) -> Option<RelayMessageSpan> {
        let end = self.index.checked_add(rows)?;
        Some(RelayMessageSpan { first: self, end })
    }
}

/// Half-open interval of messages from the same relay origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Archive, Serialize, Deserialize)]
pub struct RelayMessageSpan {
    first: RelayMessagePosition,
    end: u64,
}

impl RelayMessageSpan {
    pub const fn first(self) -> RelayMessagePosition {
        self.first
    }

    pub fn message_count(self) -> Option<u64> {
        self.end.checked_sub(self.first.index)
    }

    /// Merge overlapping or adjacent intervals from the same origin. This visits spans rather
    /// than individual messages, including when two connections sliced the same batch differently.
    pub fn coalesce(spans: &mut Vec<Self>) {
        spans.retain(|span| span.first.index < span.end);
        spans.sort_unstable();
        spans.dedup_by(|next, kept| {
            if next.first.origin == kept.first.origin && next.first.index <= kept.end {
                kept.end = kept.end.max(next.end);
                true
            } else {
                false
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_fragments_and_replicas_count_each_position_once() {
        let first = RelayMessagePosition::new([1; 16], 10);
        let another_origin = RelayMessagePosition::new([2; 16], 10);
        let mut spans = vec![
            first.offset(2).unwrap().span(4).unwrap(),
            first.span(3).unwrap(),
            first.span(3).unwrap(),
            another_origin.span(3).unwrap(),
            first.offset(6).unwrap().span(1).unwrap(),
            first.offset(8).unwrap().span(2).unwrap(),
            first.offset(10).unwrap().span(0).unwrap(),
        ];
        RelayMessageSpan::coalesce(&mut spans);
        assert_eq!(
            spans,
            [
                first.span(7).unwrap(),
                first.offset(8).unwrap().span(2).unwrap(),
                another_origin.span(3).unwrap()
            ]
        );
    }
}
