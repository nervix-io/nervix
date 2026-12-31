//! The first buffered batch of one relay unit's owner held before its fan-out, while the owners of
//! the relay's other units fan out as usual, for the public scenarios that hold a batch on one relay:
//! the unit is one partition of a partitioned relay, or the single unit of a relay that has none.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The relay units armed to hold their owner's next fan-out, the one batch each hold
//!   claims, and its reached and released observations.
//! - **Depends on.** Vocabulary identities and the shared pause barriers.
//! - **Must not know.** Relay owner tasks, dispatch permits, routes, buffers or consumers.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns test relay unit fan-out holds and their observations"
    )
)]

use nervix_models::{DomainName, RelayName, Unit};
use nervix_primitives::sync::{Arc, atomic::Ordering};

use super::{FaultInjection, pause::TestPause};

/// One unit of one relay of a domain, as a scenario names it. The domain is kept lowercase, as
/// every domain-keyed fault of the fault injection module keeps it.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub(super) struct OwnerRelayUnitFanoutPauseKey {
    domain: String,
    relay: String,
    unit: Unit,
}

impl OwnerRelayUnitFanoutPauseKey {
    fn new(domain: &str, relay: &str, unit: Unit) -> Self {
        Self {
            domain: domain.to_ascii_lowercase(),
            relay: relay.to_string(),
            unit,
        }
    }
}

impl FaultInjection {
    /// Pauses the first batch the owner of `unit` of `relay` fans out, before it acquires a
    /// dispatch permit. The owners of the relay's other units keep fanning out.
    pub fn pause_owner_relay_unit_fanout(&self, domain: &str, relay: &str, unit: Unit) {
        self.inner.owner_relay_unit_fanout_pauses.insert(
            OwnerRelayUnitFanoutPauseKey::new(domain, relay, unit),
            Arc::new(TestPause::default()),
        );
    }

    pub async fn wait_for_owner_relay_unit_fanout_pause(
        &self,
        domain: &str,
        relay: &str,
        unit: Unit,
    ) {
        let pause = self
            .owner_relay_unit_fanout_pause(&OwnerRelayUnitFanoutPauseKey::new(domain, relay, unit));
        pause.wait_until_reached().await;
    }

    pub fn release_owner_relay_unit_fanout_pause(&self, domain: &str, relay: &str, unit: Unit) {
        let pause = self
            .owner_relay_unit_fanout_pause(&OwnerRelayUnitFanoutPauseKey::new(domain, relay, unit));
        pause.release();
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one scenario-owned pause of one relay unit's owner fan-out is claimed once",
            key = "one test domain, relay and unit",
            bound = "one keyed read; its guard ends before the test-controlled wait"
        )
    )]
    pub(crate) async fn pause_owner_relay_unit_fanout_if_armed(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
    ) {
        let key = OwnerRelayUnitFanoutPauseKey::new(domain.as_str(), relay.as_str(), unit);
        let Some(pause) = self
            .inner
            .owner_relay_unit_fanout_pauses
            .get(&key)
            .map(|pause| pause.value().clone())
        else {
            return;
        };
        if pause.claimed.swap(true, Ordering::AcqRel) {
            return;
        }
        pause.reach();
        pause.wait_until_released().await;
    }

    fn owner_relay_unit_fanout_pause(&self, key: &OwnerRelayUnitFanoutPauseKey) -> Arc<TestPause> {
        let Some(pause) = self.inner.owner_relay_unit_fanout_pauses.get(key) else {
            panic!(
                "relay owner fan-out pause for unit {:?} of relay '{}' in domain '{}' is not armed",
                key.unit, key.relay, key.domain
            );
        };
        pause.value().clone()
    }
}
