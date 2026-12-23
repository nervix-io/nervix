//! The payload in which one batch of a relay travels to another node.
//!
//! Layer: data plane.
//!
//! - **Owns.** How a batch is described on its way between nodes: its relay and unit, its branch
//!   with the lifetime this node knows of it, its rows with their watermarks, and the registration
//!   of each row whose source waits for an answer. It is the same for a batch on its way to the
//!   relay's owner and for one on its way to the relay's readers.
//! - **Depends on.** The part of the relay that the batch belongs to, and the interconnect's payload.
//! - **Must not know.** Which node a batch goes to, when it is sent, or what becomes of it there.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch that goes to another node is described once for each delivery"
    )
)]

use nervix_interconnect::{RelayDelivery, RelayPayloadBranch, RelayPayloadRoute};
use nervix_models::RemoteAckTiming;

use super::{relay_part::RelayPart, *};

/// One delivery of a batch to another node.
pub(super) struct OutboundBatch<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) relay: &'a RelayName,
    /// The part of this node that the batch belongs to.
    pub(super) part: &'a RelayPart,
    pub(super) batch: &'a RelayRecordBatch,
    /// The rows of `batch` in their encoded form.
    pub(super) batch_ipc: ChargedBytes,
    /// The bytes of the rows once the other node decoded them.
    pub(super) decoded_bytes: u64,
    pub(super) route: RelayPayloadRoute,
    pub(super) delivery: RelayDelivery,
    pub(super) ack_timing: RemoteAckTiming,
    /// The registration of each row whose source waits for an answer, in the order of the rows.
    pub(super) acks: Vec<Option<RemoteAckRegistration>>,
}

impl OutboundBatch<'_> {
    pub(super) fn into_payload(self) -> RelayPayload {
        RelayPayload {
            ack_timing: self.ack_timing,
            decoded_bytes: self.decoded_bytes,
            delivery: self.delivery,
            route: self.route,
            domain: self.domain.clone(),
            relay: self.relay.clone(),
            unit: self.part.unit().unit(),
            branch: RelayPayloadBranch::new(
                BranchKey::to_remote_key(&self.batch.key),
                self.part.incarnation(),
            ),
            batch_ipc: self.batch_ipc,
            metadata: self.batch.metadata.to_remote(),
            acks: self.acks,
            admission: None,
        }
    }
}
