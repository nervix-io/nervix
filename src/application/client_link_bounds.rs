//! What a node's client link frames carry within its relay bounds.
//!
//! Layer: edges.
//!
//! - **Owns.** The largest forwarded batch beside a producer link's `Submit` envelope and the
//!   largest delivery chunk beside a consumer stream's `DeliveryChunk` envelope, within the relay
//!   encoded limit that bounds every frame the node sends and within the committed relay batch
//!   bound that bounds each batch and chunk it receives; the smallest relay bound that carries one
//!   of each; and the refusal of a bound that carries less, naming its setting.
//! - **Depends on.** The two frames' envelopes, which their links own, and the names of the two
//!   settings.
//! - **Must not know.** How the links use these sizes, or how the node resolves its bounds.
//!
//! The startup preflight builds these bounds before the node binds a listener or opens a store, so
//! a node whose bounds carry no batch or no chunk never starts, and the links it serves never meet
//! a bound too small for one frame.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::num::{NonZeroU32, NonZeroU64};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_execution::RelayEncodedBytes;
use nervix_interconnect::RelayBatchBytes;
use nervix_models::SettingDefinition as _;
use thiserror::Error;
use ubyte::ByteUnit;

use super::{client_consumers, client_producers};

/// Why a node's relay bounds cannot carry its client links.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(in crate::application) enum ClientLinkBoundsError {
    /// The bound `setting` resolved to holds less than one frame's envelope and a byte of batch or
    /// chunk beside it.
    #[error(
        "{setting} ({bound}) cannot carry one client link frame; the smallest value that does is \
         {smallest}"
    )]
    BelowSmallestFrame {
        setting: &'static str,
        bound: ByteUnit,
        smallest: ByteUnit,
    },
}

impl ClientLinkBoundsError {
    /// The refusal of `bound`, which `setting` resolved to, beside the smallest bound that works.
    fn below_smallest_frame(setting: &'static str, bound: ByteUnit) -> Report<Self> {
        Report::new(Self::BelowSmallestFrame {
            setting,
            bound,
            smallest: ClientLinkBounds::smallest_bound(),
        })
    }
}

/// The largest batch and chunk one client link frame carries within one relay bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FramePayloads {
    frame: NonZeroU64,
    /// The largest batch one producer link `Submit` frame carries.
    batch: NonZeroU64,
    /// The largest chunk one consumer stream `DeliveryChunk` frame carries.
    chunk: NonZeroU32,
}

impl FramePayloads {
    /// What one frame within `bound` carries, or the refusal naming `setting` when the bound cannot
    /// hold a batch or a chunk beside its frame's envelope.
    fn within(
        setting: &'static str,
        bound: ByteUnit,
    ) -> Result<Self, Report<ClientLinkBoundsError>> {
        let bytes = bound.as_u64();
        let Some(batch) = client_producers::largest_forwarded_batch_within(bytes) else {
            return Err(ClientLinkBoundsError::below_smallest_frame(setting, bound));
        };
        let Some(chunk) = client_consumers::largest_delivery_chunk_within(bytes) else {
            return Err(ClientLinkBoundsError::below_smallest_frame(setting, bound));
        };
        let frame = NonZeroU64::new(bytes).assured("a frame bound carrying a payload is positive");
        Ok(Self {
            frame,
            batch,
            chunk,
        })
    }
}

/// What client link frames carry within this node's relay bounds, each of which carries at least
/// one forwarded batch and one delivery chunk beside its frame's envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) struct ClientLinkBounds {
    /// Within the relay encoded limit, which bounds every frame this node sends.
    sent: FramePayloads,
    /// Within the committed relay batch bound, which bounds each batch and chunk this node
    /// receives.
    received: FramePayloads,
}

impl ClientLinkBounds {
    /// Checks this node's relay encoded limit and then its committed relay batch bound, which never
    /// exceeds that limit, and refuses the first that cannot carry one client link frame.
    pub(in crate::application) fn new(
        relay_encoded_bytes: ByteUnit,
        relay_batch_bytes: ByteUnit,
    ) -> Result<Self, Report<ClientLinkBoundsError>> {
        let sent = FramePayloads::within(RelayEncodedBytes::NAME, relay_encoded_bytes)?;
        let received = FramePayloads::within(RelayBatchBytes::NAME, relay_batch_bytes)?;
        Ok(Self { sent, received })
    }

    /// The smallest relay bound that carries one forwarded batch and one delivery chunk, each a byte
    /// beside its frame's envelope.
    pub(in crate::application) fn smallest_bound() -> ByteUnit {
        let batch = client_producers::smallest_forwarded_batch_frame();
        let chunk = client_consumers::smallest_delivery_chunk_frame();
        ByteUnit::Byte(batch.max(chunk).get())
    }

    /// The largest batch a producer this node serves for another node submits in one frame.
    pub(in crate::application) fn largest_sent_batch(&self) -> NonZeroU64 {
        self.sent.batch
    }

    /// The largest batch this node grants a producer another node forwards to it.
    pub(in crate::application) fn largest_received_batch(&self) -> NonZeroU64 {
        self.received.batch
    }

    pub(in crate::application) fn sent_frame_bytes(&self) -> NonZeroU64 {
        self.sent.frame
    }

    pub(in crate::application) fn received_frame_bytes(&self) -> NonZeroU64 {
        self.received.frame
    }

    /// The largest delivery chunk this node sends to a node serving one of its consumers.
    pub(in crate::application) fn largest_sent_chunk(&self) -> NonZeroU32 {
        self.sent.chunk
    }

    /// The largest delivery chunk this node takes for a consumer it serves for another node.
    pub(in crate::application) fn largest_received_chunk(&self) -> NonZeroU32 {
        self.received.chunk
    }
}

#[cfg(test)]
#[path = "client_link_bounds_tests.rs"]
mod tests;
