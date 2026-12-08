//! Admission and retirement of the connections bound to each authenticated peer slot.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The serving connection and its one draining predecessor at each inbound slot.
//! - **Depends on.** The validated connection binding and the peer's declared pool layout.
//! - **Must not know.** The work carried on a connection or when its streams can finish.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use super::*;

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(super) struct InboundSlotKey {
    node: ClusterNodeName,
    pub(super) class: PoolClass,
    slot: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Binding {
    process_epoch: u64,
    sequence: u64,
}

impl Binding {
    fn follows(self, predecessor: Self) -> bool {
        self.process_epoch == predecessor.process_epoch && self.sequence > predecessor.sequence
    }
}

#[derive(Default)]
pub(super) struct InboundSlot {
    serving: Option<Binding>,
    draining: Option<Binding>,
}

impl InboundSlot {
    fn admit(&mut self, binding: Binding) -> Result<(), Report<TransportError>> {
        // A dialing run advances its binding sequence only for a new attempt. Its previous
        // connection can still carry streams leased before the dialer retired the slot.
        if let Some(predecessor) = self.serving.or(self.draining)
            && !binding.follows(predecessor)
        {
            return Err(Report::new(TransportError::PoolExhausted));
        }
        if let Some(serving) = self.serving {
            if self.draining.is_some() {
                return Err(Report::new(TransportError::PoolExhausted));
            }
            self.draining = Some(serving);
        }
        self.serving = Some(binding);
        Ok(())
    }

    fn release(&mut self, binding: Binding) {
        if self.serving == Some(binding) {
            self.serving = None;
        } else {
            assert_eq!(
                self.draining,
                Some(binding),
                "the binding owns its registration"
            );
            self.draining = None;
        }
    }

    pub(super) fn connection_count(&self) -> usize {
        increment(
            usize::from(self.serving.is_some()),
            usize::from(self.draining.is_some()),
        )
    }
}

pub(super) struct InboundConnectionRegistration {
    state: TransportState,
    key: InboundSlotKey,
    binding: Binding,
}

impl Drop for InboundConnectionRegistration {
    fn drop(&mut self) {
        if let Entry::Occupied(mut entry) = self.state.inbound_slots.entry(self.key.clone()) {
            let slot = entry.get_mut();
            slot.release(self.binding);
            if slot.connection_count() == 0 {
                entry.remove();
            }
        }
        self.state.decrement_peer(&self.key.node);
    }
}

impl TransportState {
    pub(super) fn register_inbound_slot(
        &self,
        hello: &ConnectionHello,
    ) -> Result<InboundConnectionRegistration, Report<TransportError>> {
        let slot = hello.slot;
        let class = hello.class;
        if slot >= class.connections_per_peer() {
            return Err(Report::new(TransportError::InvalidConnectionSlot {
                class,
                slot,
            }));
        }
        let key = InboundSlotKey {
            node: hello.node_id.clone(),
            class,
            slot,
        };
        let binding = Binding {
            process_epoch: hello.process_epoch,
            sequence: hello.binding_sequence,
        };
        let mut occupied = self.inbound_slots.entry(key.clone()).or_default();
        occupied.admit(binding)?;
        drop(occupied);
        self.increment_peer(&key.node);
        Ok(InboundConnectionRegistration {
            state: self.clone(),
            key,
            binding,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding(sequence: u64) -> Binding {
        Binding {
            process_epoch: 1,
            sequence,
        }
    }

    #[test]
    fn a_slot_admits_one_replacement_until_its_predecessor_releases() {
        let mut slot = InboundSlot::default();
        slot.admit(binding(1)).assured("the slot is empty");
        slot.admit(binding(2))
            .assured("the first successor can overlap");
        assert_eq!(slot.connection_count(), 2);
        assert!(
            slot.admit(binding(3)).is_err(),
            "the third connection must wait"
        );

        slot.release(binding(1));
        slot.admit(binding(3))
            .assured("the draining place is free again");
        assert_eq!(slot.serving, Some(binding(3)));
        assert_eq!(slot.draining, Some(binding(2)));

        slot.release(binding(3));
        assert_eq!(slot.connection_count(), 1);
        assert!(
            slot.admit(binding(1)).is_err(),
            "a delayed attempt cannot replace a later one"
        );
        slot.admit(binding(4))
            .assured("a closed successor left a serving place");
        slot.release(binding(2));
        assert_eq!(slot.serving, Some(binding(4)));
        assert_eq!(slot.draining, None);
    }

    #[test]
    fn a_different_peer_run_waits_for_the_slot_to_be_free() {
        let mut slot = InboundSlot::default();
        slot.admit(binding(1)).assured("the slot is empty");
        let next_run = Binding {
            process_epoch: 2,
            sequence: 1,
        };
        assert!(slot.admit(next_run).is_err());
        slot.release(binding(1));
        slot.admit(next_run)
            .assured("the next run can bind the empty slot");
    }

    #[nervix_primitives::test]
    async fn a_slot_outside_its_pool_cannot_create_capacity() {
        let fixture =
            crate::tests::bound_transports_with_options(TransportOptions::default()).await;
        let dialer = &fixture.transport_a;
        let acceptor = &fixture.transport_b;
        let class = PoolClass::Relay;
        let outside = class.connections_per_peer();
        let mut hello = ConnectionHello {
            class,
            slot: outside,
            binding_sequence: 1,
            process_epoch: dialer.inner.process_epoch,
            node_id: dialer.node_id().clone(),
            advertised_host: "localhost".to_string(),
            prerequisites: dialer.local_prerequisites(),
        };
        let refused = acceptor.inner.register_inbound_slot(&hello);
        assert!(matches!(
            refused,
            Err(error)
                if matches!(error.current_context(), TransportError::InvalidConnectionSlot {
                    class: PoolClass::Relay,
                    slot,
                } if *slot == outside)
        ));
        assert!(acceptor.inner.inbound_slots.is_empty());

        hello.slot = 0;
        let registered = acceptor
            .inner
            .register_inbound_slot(&hello)
            .assured("the relay's first slot is in its pool");
        drop(registered);
        assert!(acceptor.inner.inbound_slots.is_empty());
        dialer.shutdown(crate::test_teardown_ceiling()).await;
        acceptor.shutdown(crate::test_teardown_ceiling()).await;
    }
}
