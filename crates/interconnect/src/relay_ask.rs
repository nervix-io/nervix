//! One question to the receiver of a relay batch, written whole before it is asked.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The encoded form of a delivery's grant request together with the encoded batch the
//!   grant is asked for, and the room the request is expected to take.
//! - **Depends on.** The relay wire models, the typed codec and execution admission.
//! - **Must not know.** Connections, streams, a receiver's turns, runtime graphs or the
//!   acknowledgement records of a delivery.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::mem::size_of;

use arch_into::ArchInto as _;
use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_execution::{Attempt, BufferLimitExceeded, Cancellation, ChargedBytes, Reservation};
use nervix_models::{
    ClusterNodeName, DomainName, RelayName, RemoteAckRegistration, RemoteAckTiming,
    RemoteRuntimeRecordMetadata,
};
use rkyv::Archived;

use crate::{
    RelayDelivery, TransportError,
    wire::{self, RelayGrantRequest, RelayMetadata},
};

/// One batch as its receiver is asked to take it: the request that describes the batch, and the
/// encoded batch, which follows once the receiver granted it room.
///
/// The ask is whole before it is sent, so nothing of it waits for memory while it holds the
/// receiver's streams. The same ask can be sent again while nobody knows what became of it.
#[derive(Debug)]
pub struct RelayAsk {
    pub(crate) delivery: RelayDelivery,
    pub(crate) domain: DomainName,
    pub(crate) relay: RelayName,
    /// The sender's validated policy, retained for this delivery across live updates.
    pub(crate) ack_timing: RemoteAckTiming,
    /// Logical decoded bytes measured by the canonical runtime batch owner.
    pub(crate) decoded_bytes: u64,
    pub(crate) admission: Option<RemoteAckRegistration>,
    /// The encoded [`RelayGrantRequest`].
    pub(crate) request: ChargedBytes,
    /// The batch's Arrow IPC body. Deliveries of one batch to several receivers can share it.
    pub(crate) body: ChargedBytes,
}

/// Writes the asks of one run of this node.
#[derive(Debug, Clone, Copy)]
pub struct RelayAskWriter {
    /// The process epoch of the run that asks.
    sender_epoch: u64,
    /// The most bytes one encoded request may take.
    limit: u64,
}

impl RelayAskWriter {
    pub(crate) fn new(sender_epoch: u64, limit: u64) -> Self {
        Self {
            sender_epoch,
            limit,
        }
    }

    /// The room the request for a batch of `rows` is expected to take when `registrar` waits for
    /// an answer to every one of them. A request that turns out longer grows its charge, or names
    /// what it needs when there is no room.
    pub fn estimate(self, rows: usize, registrar: Option<&ClusterNodeName>) -> u64 {
        // Each row's registration writes the registrar's name.
        let name = match registrar {
            Some(node) => node.as_str().len(),
            None => 0,
        };
        let row = size_of::<Archived<RemoteRuntimeRecordMetadata>>()
            .checked_add(size_of::<Archived<Option<RemoteAckRegistration>>>())
            .and_then(|row| row.checked_add(name))
            .assured("a node name and one row's description fit in usize");
        let described: u64 = rows
            .checked_mul(row)
            .assured("the rows of one batch are held in memory, and so is what describes them")
            .arch_into();
        described
            .checked_add(wire::INITIAL_MESSAGE_CHARGE)
            .assured("the description of one batch leaves room for one accounting granule")
            .min(self.limit)
    }

    /// One attempt at writing the ask that `metadata` describes and `body` carries, with its
    /// request under `charge`. A request that outgrows the charge while its class has no room hands
    /// the description back with the charge it needs.
    ///
    /// The request describes every row of the batch: when it was ingested, and where its
    /// acknowledgement goes. A batch of very many small rows therefore outgrows what this node
    /// encodes for one relay operation long before its body does. Such a batch fails with
    /// [`TransportError::RelayRowDescriptions`], and its sender asks for a part of it instead.
    pub fn write(
        self,
        delivery: RelayDelivery,
        metadata: RelayMetadata,
        body: ChargedBytes,
        charge: Reservation,
        cancellation: &Cancellation,
    ) -> Attempt<Result<RelayAsk, Report<TransportError>>, RelayMetadata> {
        let domain = metadata.domain.clone();
        let relay = metadata.relay.clone();
        let ack_timing = metadata.ack_timing;
        let decoded_bytes = metadata.decoded_bytes;
        let admission = metadata.admission.clone();
        let request = RelayGrantRequest {
            sender_epoch: self.sender_epoch,
            delivery,
            body_bytes: body.len().arch_into(),
            metadata,
        };
        let written = wire::encode_rkyv_attempt(request, charge, self.limit, cancellation);
        match written {
            Attempt::Finished(Ok(request)) => Attempt::Finished(Ok(RelayAsk {
                delivery,
                domain,
                relay,
                ack_timing,
                decoded_bytes,
                admission,
                request,
                body,
            })),
            Attempt::Finished(Err(error)) if error.contains::<BufferLimitExceeded>() => {
                let refusal = TransportError::RelayRowDescriptions { limit: self.limit };
                Attempt::Finished(Err(error.change_context(refusal)))
            }
            Attempt::Finished(Err(error)) => Attempt::Finished(Err(error)),
            Attempt::Short { input, needed } => Attempt::Short {
                input: input.metadata,
                needed,
            },
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_execution::{Executor, MemoryClass};
    use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, Timestamp, Unit};

    use super::*;
    use crate::RelayPayloadRoute;

    const DELIVERY: RelayDelivery = RelayDelivery {
        channel_incarnation: [7; 16],
        sequence: 0,
    };

    fn registrar() -> ClusterNodeName {
        ClusterNodeName::parse("a-node-with-a-longer-name").assured("the fixture's name is valid")
    }

    /// The description of a batch of `rows` whose sender waits for an answer to every one of them.
    fn described(rows: usize) -> RelayMetadata {
        let registration = |ack_id| RemoteAckRegistration {
            ack_id,
            registrar: ClusterNodeIdentity::new(registrar(), ClusterNodeIncarnation::new(1)),
        };
        RelayMetadata {
            ack_timing: RemoteAckTiming::default(),
            decoded_bytes: 64,
            route: RelayPayloadRoute::Ingress { installed_by: None },
            domain: DomainName::parse("asks").assured("the fixture's domain is valid"),
            relay: RelayName::parse("records").assured("the fixture's relay is valid"),
            unit: Unit::SINGLE,
            branch: None,
            metadata: vec![
                RemoteRuntimeRecordMetadata {
                    ingested_at_low_watermark: Timestamp::from_unix_nanos(1),
                    ingested_at_high_watermark: Timestamp::from_unix_nanos(2),
                };
                rows
            ],
            acks: (0..rows)
                .map(|row| Some(registration(row.arch_into())))
                .collect(),
            admission: Some(registration(u64::MAX)),
        }
    }

    fn body(executor: &Executor) -> ChargedBytes {
        executor
            .try_charge_owned(MemoryClass::Relay, vec![7; 8])
            .assured("an eight-byte body fits relay memory")
    }

    /// An ask whose request takes the room it was expected to take is written in one attempt, and
    /// keeps no more of it than the request needs.
    #[test]
    fn the_estimate_covers_the_request_of_every_batch_size() {
        let executor = Executor::default();
        let writer = RelayAskWriter::new(3, executor.limits().relay_encoded_bytes.as_u64());
        for rows in [0, 1, 7, 1_000, 20_000] {
            let estimate = writer.estimate(rows, Some(&registrar()));
            let charge = executor
                .try_reserve(MemoryClass::Relay, estimate)
                .assured("the fixture's request fits relay memory");
            let written = writer.write(
                DELIVERY,
                described(rows),
                body(&executor),
                charge,
                &Cancellation::cooperative(),
            );
            let Attempt::Finished(Ok(ask)) = written else {
                panic!("the request of {rows} rows is written at once");
            };
            let length: u64 = ask.request.len().arch_into();
            assert!(length <= estimate, "{rows} rows: {length} of {estimate}");
            assert!(
                estimate <= length + 2 * wire::INITIAL_MESSAGE_CHARGE,
                "{rows} rows: {length} of {estimate}"
            );
        }
    }

    /// A request without room gives its description back whole, so it can be written again.
    #[test]
    fn a_request_without_room_gives_its_description_back() {
        let executor = Executor::default();
        let writer = RelayAskWriter::new(3, executor.limits().relay_encoded_bytes.as_u64());
        let charge = executor
            .try_reserve(MemoryClass::Relay, 16)
            .assured("the fixture's charge fits relay memory");
        let body = body(&executor);
        let taken = executor
            .try_reserve(
                MemoryClass::Relay,
                executor.memory(MemoryClass::Relay).available_bytes(),
            )
            .assured("the fixture takes what is free");
        let written = writer.write(
            DELIVERY,
            described(100),
            body,
            charge,
            &Cancellation::cooperative(),
        );
        let Attempt::Short { input, needed } = written else {
            panic!("nothing is free for the request to grow into");
        };
        assert_eq!(input, described(100));
        assert!(needed > 16);
        drop(taken);
    }
}
