//! What one relay delivery is charged to its receiver's relay memory, from the grant that asks for
//! its body until its rows are acknowledged.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The parts of a delivery's one charge and their sum, the division of that charge
//!   between the owners whose lifetimes end its parts, and whether the delivery has more rows than
//!   its receiver can wait for room for.
//! - **Depends on.** The grant request, the node's operation limits, the charges of a channel
//!   watermark and of acknowledgement watches, and the execution budgets.
//! - **Must not know.** The grant's stream, its answer's wire form, relays, branches, or what a row
//!   carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a receiver charges every relay delivery it grants"
    )
)]

use std::num::NonZeroUsize;

use nervix_execution::{AdmissionError, OperationLimits};

use super::{relay_watermarks::RelayChannelWatermarks, *};
use crate::RemoteAckWatchCharge;

/// Everything one relay delivery needs of its receiver's relay memory.
///
/// The receiver takes it as one charge while the delivery holds nothing of the class, and every
/// later step of the delivery draws from its part of it. A step that asked the class for more would
/// wait behind the deliveries that wait for this one's memory.
#[derive(Debug)]
pub(super) struct RelayDeliveryCharge {
    /// The body, the largest batch this node decodes and the room to decode it, with the
    /// acknowledgement watches, the metadata and the watermark the delivery's outcome records.
    whole_bytes: u64,
    /// The rows whose acknowledgements the delivery asks this node to report.
    ack_watches: Option<NonZeroUsize>,
    /// The grant request's metadata, which the delivery's record keeps.
    metadata_bytes: u64,
    /// The rows of the delivery.
    rows: usize,
    /// The most one relay operation of this node holds at once, which its relay class has room for
    /// twice.
    whole_operation_bytes: u64,
}

/// A granted delivery's charge, divided between the owners whose lifetimes end its parts.
pub(super) struct RelayDeliveryReservations {
    /// The body, the largest batch this node decodes and the room to decode it.
    pub(super) operation: Reservation,
    pub(super) ack_watches: Option<RemoteAckWatchCharge>,
    pub(super) metadata: Reservation,
    pub(super) watermark: Reservation,
}

impl RelayDeliveryCharge {
    /// What the delivery `grant` asks for needs on a node with `limits`, when the grant's decoded
    /// metadata is charged `metadata_bytes`.
    pub(super) fn of(
        grant: &RelayGrantRequest,
        metadata_bytes: u64,
        limits: &OperationLimits,
    ) -> Result<Self, Report<TransportError>> {
        let ack_watches = NonZeroUsize::new(grant.metadata.acks.iter().flatten().count());
        let ack_watch_bytes = match ack_watches {
            Some(watches) => RemoteAckWatchCharge::bytes(watches),
            None => 0,
        };
        let overflow = || TransportError::RelayGrant("relay operation limits overflow".to_string());
        let whole_operation_bytes = limits.relay_operation_bytes().ok_or_else(overflow)?;
        let parts = [
            grant.body_bytes,
            limits.relay_decoding_bytes().ok_or_else(overflow)?,
            ack_watch_bytes,
            metadata_bytes,
            RelayChannelWatermarks::watermark_charge(),
        ];
        let mut whole_bytes: u64 = 0;
        for part in parts {
            whole_bytes = whole_bytes.checked_add(part).ok_or_else(overflow)?;
        }
        Ok(Self {
            whole_bytes,
            ack_watches,
            metadata_bytes,
            rows: grant.metadata.acks.len(),
            whole_operation_bytes,
        })
    }

    /// The size of the one charge the delivery takes.
    pub(super) fn bytes(&self) -> u64 {
        self.whole_bytes
    }

    /// Take the delivery's one charge from the relay class of `executor`, waiting behind the
    /// operations that asked for room before, and divide it between the owners of its parts.
    ///
    /// # Errors
    ///
    /// Fails when the whole class could never hold the delivery, or when it is closed.
    pub(super) async fn reserve(
        &self,
        executor: &Executor,
    ) -> Result<RelayDeliveryReservations, Report<AdmissionError>> {
        let charge = executor
            .reserve(MemoryClass::Relay, self.whole_bytes)
            .await?;
        let (metadata, charge) = charge
            .split(self.metadata_bytes)
            .assured("the whole charge is a sum that includes the metadata's");
        let (watermark, charge) = charge
            .split(RelayChannelWatermarks::watermark_charge())
            .assured("the whole charge is a sum that includes the watermark's");
        let (ack_watches, operation) = match self.ack_watches {
            Some(watches) => {
                let (ack_watches, operation) = RemoteAckWatchCharge::split_from(charge, watches)
                    .assured("the whole charge is a sum that includes the watches'");
                (Some(ack_watches), operation)
            }
            None => (None, charge),
        };
        Ok(RelayDeliveryReservations {
            operation,
            ack_watches,
            metadata,
            watermark,
        })
    }

    /// Whether the delivery has more rows than this node can wait for room for, so that its sender
    /// is asked for fewer of them at once. The relay class of the node holds `capacity` bytes, and
    /// the batches the node itself sends in parts hold `in_parts` of them.
    ///
    /// That is so when the whole class could never hold the delivery. It is so as well when the
    /// class could not hold it beside those parts. What they hold comes back only once their rows
    /// are answered, and the way of those rows can lead back here in this very delivery, which would
    /// then wait for itself. Only a single row, which has no smaller part, waits for them.
    ///
    /// The delivery also waits for the parts while they leave less than one whole operation, as
    /// several batches in parts at once can. A smaller delivery would carry few rows then, and the
    /// sender goes on with no more rows at a time than it was once asked for, so the rest of its
    /// batch would go a few rows at a time.
    pub(super) fn has_too_many_rows(&self, capacity: u64, in_parts: u64) -> bool {
        if self.whole_bytes > capacity {
            return true;
        }
        // The count is read beside the class, so for a moment it can be ahead of it.
        let Some(beside_parts) = capacity.checked_sub(in_parts) else {
            return false;
        };
        self.rows > 1
            && self.whole_bytes > beside_parts
            && beside_parts >= self.whole_operation_bytes
    }
}

#[cfg(test)]
mod tests {
    use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, DomainName, RelayName};

    use super::*;
    use crate::{RelayMessagePosition, RelayPayloadRoute};

    fn registration(ack_id: u64) -> RemoteAckRegistration {
        RemoteAckRegistration {
            ack_id,
            registrar: ClusterNodeIdentity::new(
                ClusterNodeName::parse("sender").assured("the fixture's node name is valid"),
                ClusterNodeIncarnation::new(1),
            ),
        }
    }

    /// A grant request for a body of `body_bytes` that decodes into `decoded_bytes`, with one
    /// registration for every `true` in `registered`.
    fn grant(body_bytes: u64, decoded_bytes: u64, registered: &[bool]) -> RelayGrantRequest {
        let acks = registered
            .iter()
            .map(|registered| registered.then(|| registration(2)))
            .collect();
        RelayGrantRequest {
            sender_epoch: 1,
            delivery: RelayDelivery {
                channel_incarnation: [1; 16],
                sequence: 0,
            },
            body_bytes,
            metadata: wire::RelayMetadata {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes,
                route: RelayPayloadRoute::Routed(RelayMessagePosition::new([1; 16], 0)),
                domain: DomainName::parse("charged").assured("the fixture's domain is valid"),
                relay: RelayName::parse("records").assured("the fixture's relay is valid"),
                unit: nervix_models::Unit::SINGLE,
                branch: None,
                key: nervix_models::RemoteBranchKey::Unparametrized,
                metadata: Vec::new(),
                acks,
                admission: Some(registration(1)),
            },
        }
    }

    /// A delivery's body, decoding, watches, metadata and watermark are one admission of the class,
    /// and each part returns with its own owner.
    #[nervix_primitives::test]
    async fn a_delivery_takes_every_part_it_needs_in_one_charge() {
        let executor = Executor::default();
        let limits = executor.limits();
        let memory = || executor.memory(MemoryClass::Relay);
        let charge =
            RelayDeliveryCharge::of(&grant(700, 900, &[true, false, true, true]), 256, limits)
                .assured("the fixture's sizes fit in u64");
        let operation =
            700 + limits.relay_decoded_bytes.as_u64() + limits.relay_scratch_bytes.as_u64();
        let watches = RemoteAckWatchCharge::bytes(
            NonZeroUsize::new(3).assured("the fixture registers three rows"),
        );
        let watermark = RelayChannelWatermarks::watermark_charge();
        assert_eq!(charge.bytes(), operation + watches + 256 + watermark);
        let granted = memory().granted;

        let RelayDeliveryReservations {
            operation: operation_memory,
            ack_watches,
            metadata: metadata_memory,
            watermark: watermark_memory,
        } = charge
            .reserve(&executor)
            .await
            .assured("an idle relay budget holds one delivery");
        assert_eq!(memory().granted, granted + 1, "the parts are one admission");
        assert_eq!(memory().reserved_bytes, charge.bytes());
        assert_eq!(operation_memory.bytes(), operation);
        assert_eq!(metadata_memory.bytes(), 256);
        assert_eq!(watermark_memory.bytes(), watermark);
        drop((operation_memory, metadata_memory, watermark_memory));
        assert_eq!(
            memory().reserved_bytes,
            watches,
            "the watches outlive the rest of their delivery"
        );
        drop(ack_watches);
        assert_eq!(memory().reserved_bytes, 0);
    }

    /// A delivery none of whose rows asks for its acknowledgement is charged for no watch.
    #[nervix_primitives::test]
    async fn a_delivery_without_registered_rows_is_charged_for_no_watch() {
        let executor = Executor::default();
        let charge =
            RelayDeliveryCharge::of(&grant(700, 900, &[false, false]), 256, executor.limits())
                .assured("the fixture's sizes fit in u64");
        let limits = executor.limits();
        assert_eq!(
            charge.bytes(),
            700 + limits.relay_decoded_bytes.as_u64()
                + limits.relay_scratch_bytes.as_u64()
                + 256
                + RelayChannelWatermarks::watermark_charge()
        );
        let reservations = charge
            .reserve(&executor)
            .await
            .assured("an idle relay budget holds one delivery");
        assert!(reservations.ack_watches.is_none());
    }

    /// A delivery is asked for with fewer rows when the class can hold it neither at all nor beside
    /// the parts of the batches this node sends, unless those leave less than one operation or the
    /// delivery is a single row.
    #[test]
    fn a_delivery_the_class_has_no_room_for_beside_the_parts_has_too_many_rows() {
        let limits = OperationLimits::default();
        let operation = limits
            .relay_operation_bytes()
            .assured("the default limits fit in u64");
        let charge_of = |body_bytes, rows: usize| {
            RelayDeliveryCharge::of(&grant(body_bytes, 900, &vec![true; rows]), 256, &limits)
                .assured("the fixture's sizes fit in u64")
        };
        let several = charge_of(700, 4096);
        let needed = several.bytes();
        assert!(needed < operation);
        let capacity = operation * 2;
        for (capacity, in_parts, too_many) in [
            (capacity, 0, false),
            (needed, 0, false),
            (needed - 1, 0, true),
            // The parts leave one whole operation, and the delivery needs less than that.
            (capacity, operation, false),
        ] {
            assert_eq!(
                several.has_too_many_rows(capacity, in_parts),
                too_many,
                "{needed} bytes of {capacity}, of which parts hold {in_parts}"
            );
        }

        // The longest body and the watches of these rows together need more than an operation.
        let longest = limits.relay_encoded_bytes.as_u64();
        let several = charge_of(longest, 4096);
        let needed = several.bytes();
        assert!(operation < needed && needed < capacity);
        for (in_parts, too_many) in [
            (0, false),
            (capacity - needed, false),
            (capacity - needed + 1, true),
            (capacity - operation, true),
            (capacity - operation + 1, false),
            (capacity, false),
            (capacity + 1, false),
        ] {
            assert_eq!(
                several.has_too_many_rows(capacity, in_parts),
                too_many,
                "{needed} bytes beside parts that hold {in_parts} of {capacity}"
            );
        }

        let single = charge_of(longest, 1);
        assert!(operation < single.bytes());
        assert!(!single.has_too_many_rows(capacity, capacity - operation));
        assert!(single.has_too_many_rows(single.bytes() - 1, 0));
    }

    /// Sizes that overflow are a refusal of the grant, never a smaller charge.
    #[test]
    fn sizes_beyond_the_address_space_are_refused() {
        let refusal =
            RelayDeliveryCharge::of(&grant(u64::MAX, 900, &[]), 256, &OperationLimits::default())
                .expect_err("the operation of a body of u64::MAX bytes does not fit in u64");
        assert!(matches!(
            refusal.current_context(),
            TransportError::RelayGrant(_)
        ));
    }
}
