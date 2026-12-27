//! The memory a node's graphs hold, as the node counts it: one total and a line for each kind of
//! holder.
//!
//! Layer: vocabulary.
//! - **Owns.** The closed set of holder kinds, a node's report of what its graphs hold, and what an
//!   inspection shows of a node whose report it could not obtain.
//! - **Depends on.** Serialization primitives.
//! - **Must not know.** How a node counts its bytes, which holder holds what, or how a report
//!   travels between nodes.
//!
//! The total counts a buffer that several batches share once. A line counts what holders of its
//! kind hold now, so a batch that two kinds hold counts in both lines and memory that only work
//! outside the listed holders keeps alive counts in none: the lines need not add up to the total.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::fmt;

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

/// A kind of holder of the memory a node's graphs hold. Each has one line in a node's held
/// memory.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum HeldMemoryHolder {
    /// An ingestor's ingest group, open or finished until it is routed, and a payload it holds
    /// before decoding.
    Ingest,
    /// Route buffers and collect buffers, until their flush.
    Buffers,
    /// A relay's content: what its owner buffer, its hand-off and its readers' queues hold.
    Relays,
    /// A batch that waits for room in a relay, and a forwarder's pending batch.
    WaitingForRoom,
    /// A delivery between nodes: the sender's encoded body, and on the receiver the body, the
    /// decoded batch and the scratch that decoding needs.
    Deliveries,
    /// An emitter's buffered records and what it prepared from them until the destination answers.
    Emitters,
    /// A generator's output until a relay takes it.
    Generators,
    /// Processor and materialized relay state, including copies retained for publication.
    State,
    /// The model sessions the node has loaded for its inferencers, each once however many branches,
    /// units and inferencers run it: the model's weights, its graph and kernels, the copies ONNX
    /// Runtime packs of the weights, and the pool a session that keeps its working memory keeps
    /// for its runs, the state tensors its runs return included.
    Sessions,
    /// The working memory of inferencer model runs in progress, for as long as each runs.
    Runs,
    /// A WASM processor guest's linear memory and table, for as long as the guest lives.
    Guests,
    /// Live branches' runtime structures, channels and per-branch metric series on this node.
    Branches,
}

impl HeldMemoryHolder {
    /// Every kind, in the order a report lists them.
    pub const ALL: [Self; 12] = [
        Self::Ingest,
        Self::Buffers,
        Self::Relays,
        Self::WaitingForRoom,
        Self::Deliveries,
        Self::Emitters,
        Self::Generators,
        Self::State,
        Self::Sessions,
        Self::Runs,
        Self::Guests,
        Self::Branches,
    ];

    /// The name a text rendering and a metric label give the kind.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ingest => "ingest",
            Self::Buffers => "buffers",
            Self::Relays => "relays",
            Self::WaitingForRoom => "waiting_for_room",
            Self::Deliveries => "deliveries",
            Self::Emitters => "emitters",
            Self::Generators => "generators",
            Self::State => "state",
            Self::Sessions => "sessions",
            Self::Runs => "runs",
            Self::Guests => "guests",
            Self::Branches => "branches",
        }
    }

    /// The kind's place in [`Self::ALL`].
    pub const fn index(self) -> usize {
        match self {
            Self::Ingest => 0,
            Self::Buffers => 1,
            Self::Relays => 2,
            Self::WaitingForRoom => 3,
            Self::Deliveries => 4,
            Self::Emitters => 5,
            Self::Generators => 6,
            Self::State => 7,
            Self::Sessions => 8,
            Self::Runs => 9,
            Self::Guests => 10,
            Self::Branches => 11,
        }
    }
}

impl fmt::Display for HeldMemoryHolder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What holders of one kind hold on a node now.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct HeldMemoryLine {
    pub holder: HeldMemoryHolder,
    pub bytes: u64,
}

/// The memory a node's graphs held when the node was asked: the total, with every buffer that
/// batches share counted once, and one line for each kind of holder in [`HeldMemoryHolder::ALL`]
/// order.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HeldMemoryReport {
    pub total_bytes: u64,
    pub lines: Vec<HeldMemoryLine>,
}

impl HeldMemoryReport {
    /// What holders of `holder`'s kind hold, or nothing when the report has no line for it.
    pub fn bytes_of(&self, holder: HeldMemoryHolder) -> Option<u64> {
        self.lines
            .iter()
            .find(|line| line.holder == holder)
            .map(|line| line.bytes)
    }
}

/// Renders `total=<bytes>` and then `<holder>=<bytes>` for every line, separated by spaces, as
/// `DESCRIBE CLUSTER` and `SHOW NODES` print a node's held memory.
impl fmt::Display for HeldMemoryReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "total={}", self.total_bytes)?;
        for line in &self.lines {
            write!(f, " {}={}", line.holder, line.bytes)?;
        }
        Ok(())
    }
}

/// What an inspection shows of a live node's held memory.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum NodeHeldMemory {
    /// The figures the node reported when the node that answered asked it.
    Reported(HeldMemoryReport),
    /// The node that answered asked and obtained no figures: the node left, or its answer failed.
    Unavailable {
        /// Why, as the node that answered describes it.
        reason: String,
    },
}

/// Renders the figures as [`HeldMemoryReport`] does, or `not available: <reason>`.
impl fmt::Display for NodeHeldMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reported(report) => report.fmt(f),
            Self::Unavailable { reason } => write!(f, "not available: {reason}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_holder_has_its_place_and_a_distinct_name() {
        for (index, holder) in HeldMemoryHolder::ALL.into_iter().enumerate() {
            assert_eq!(holder.index(), index);
        }
        let mut names = HeldMemoryHolder::ALL.map(HeldMemoryHolder::as_str).to_vec();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), HeldMemoryHolder::ALL.len());
    }

    #[test]
    fn a_report_renders_its_total_and_every_line_in_order() {
        let report = HeldMemoryReport {
            total_bytes: 40,
            lines: HeldMemoryHolder::ALL
                .into_iter()
                .zip(1_u64..)
                .map(|(holder, bytes)| HeldMemoryLine { holder, bytes })
                .collect(),
        };
        assert_eq!(
            report.to_string(),
            "total=40 ingest=1 buffers=2 relays=3 waiting_for_room=4 deliveries=5 emitters=6 \
             generators=7 state=8 sessions=9 runs=10 guests=11 branches=12"
        );
        assert_eq!(report.bytes_of(HeldMemoryHolder::Deliveries), Some(5));
        assert_eq!(
            NodeHeldMemory::Unavailable {
                reason: "the node left".to_string()
            }
            .to_string(),
            "not available: the node left"
        );
    }
}
