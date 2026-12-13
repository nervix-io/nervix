//! Scenario-owned refusal of one processor route's next relay forward.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Arming and observing one refused forward for an exact domain, processor and relay.
//! - **Depends on.** Vocabulary identities and the shared test injector.
//! - **Must not know.** Graph placement, routing, or acknowledgement decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the scenario-only processor forward refusal")
)]

use super::*;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct ProcessorForwardFaultKey {
    domain: DomainName,
    processor: ModelName,
    relay: RelayName,
}

impl ProcessorForwardFaultKey {
    fn new(domain: &DomainName, processor: &ModelName, relay: &RelayName) -> Self {
        Self {
            domain: domain.clone(),
            processor: processor.clone(),
            relay: relay.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ProcessorForwardFaultState {
    Armed,
    Fired,
}

impl FaultInjection {
    pub fn refuse_next_processor_forward(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        relay: &RelayName,
    ) {
        let key = ProcessorForwardFaultKey::new(domain, processor, relay);
        self.inner
            .processor_forward_faults
            .insert(key, ProcessorForwardFaultState::Armed);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one scenario-owned refusal is read only in a testing build",
            key = "one domain, processor and output relay",
            bound = "one keyed read and update; its guard ends before dispatch continues"
        )
    )]
    pub(crate) fn take_processor_forward_refusal(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        relay: &RelayName,
    ) -> bool {
        let key = ProcessorForwardFaultKey::new(domain, processor, relay);
        let Some(mut state) = self.inner.processor_forward_faults.get_mut(&key) else {
            return false;
        };
        if *state != ProcessorForwardFaultState::Armed {
            return false;
        }
        *state = ProcessorForwardFaultState::Fired;
        true
    }

    pub fn processor_forward_refusal_fired(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        relay: &RelayName,
    ) -> bool {
        let key = ProcessorForwardFaultKey::new(domain, processor, relay);
        self.inner
            .processor_forward_faults
            .get(&key)
            .is_some_and(|state| *state == ProcessorForwardFaultState::Fired)
    }
}
