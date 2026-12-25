//! Relays a scenario keeps from handing on what they hold, so that a batch stays in its relay
//! although its readers are there.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The domains whose emitters take nothing from their relays, the domains whose relays
//!   deliver nothing to the readers on other nodes, and the end of each hold.
//! - **Depends on.** Vocabulary identities and execution-sensitive watch channels from the
//!   primitive boundary.
//! - **Must not know.** A relay's places and readers, how a delivery runs, or what an emitter does
//!   with its input.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns the holds a scenario puts on a relay's readers and their releases"
    )
)]

use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use nervix_models::DomainName;

use super::FaultInjection;

/// The domains whose relays hand nothing on, by who would take it. A domain is kept lowercase, as
/// every domain-keyed fault of the fault injection module keeps it.
#[derive(Debug, Clone, Default)]
pub(super) struct HeldRelayReads {
    by_emitters: BTreeSet<String>,
    by_other_nodes: BTreeSet<String>,
}

impl HeldRelayReads {
    fn hold_emitters_of(&self, domain: &DomainName) -> bool {
        self.by_emitters
            .contains(&domain.as_str().to_ascii_lowercase())
    }

    fn hold_deliveries_of(&self, domain: &DomainName) -> bool {
        self.by_other_nodes
            .contains(&domain.as_str().to_ascii_lowercase())
    }
}

impl FaultInjection {
    /// Keeps the emitters of `domain` from taking anything out of their relays until
    /// [`Self::release_emitter_reads`]. They go on with what they took before, and answer their
    /// commands.
    pub fn hold_emitter_reads(&self, domain: &str) {
        self.inner.held_relay_reads.send_modify(|held| {
            held.by_emitters.insert(domain.to_ascii_lowercase());
        });
    }

    pub fn release_emitter_reads(&self, domain: &str) {
        self.inner.held_relay_reads.send_modify(|held| {
            held.by_emitters.remove(&domain.to_ascii_lowercase());
        });
    }

    /// Keeps the relays of `domain` from delivering what they hold to the readers on other nodes
    /// until [`Self::release_relay_forwards`].
    pub fn hold_relay_forwards(&self, domain: &str) {
        self.inner.held_relay_reads.send_modify(|held| {
            held.by_other_nodes.insert(domain.to_ascii_lowercase());
        });
    }

    pub fn release_relay_forwards(&self, domain: &str) {
        self.inner.held_relay_reads.send_modify(|held| {
            held.by_other_nodes.remove(&domain.to_ascii_lowercase());
        });
    }

    /// Whether the emitters of `domain` take nothing from their relays now.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "an emitter reads the scenario's hold once per turn of its loop, in a \
                      testing build only",
            key = "one test domain",
            bound = "one read of a retained watch value; its guard ends with the call"
        )
    )]
    pub(crate) fn emitter_reads_are_held(&self, domain: &DomainName) -> bool {
        self.inner
            .held_relay_reads
            .borrow()
            .hold_emitters_of(domain)
    }

    /// Waits until a scenario changes whether the emitters of `domain` take anything from their
    /// relays, which `held` says of the time of the call.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "an emitter hears of the scenario's hold while it waits, in a testing build \
                      only",
            key = "one test domain",
            bound = "one subscription to a retained watch value for the length of one wait"
        )
    )]
    pub(crate) async fn emitter_reads_change(&self, domain: &DomainName, held: bool) {
        self.inner
            .held_relay_reads
            .subscribe()
            .wait_for(|now| now.hold_emitters_of(domain) != held)
            .await
            .assured("the injector keeps the publication sender for as long as it lives");
    }

    /// Waits while the relays of `domain` deliver nothing to the readers on other nodes.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a relay's delivery to another node waits out the scenario's hold before it \
                      takes its next batch, in a testing build only",
            key = "one test domain",
            bound = "one subscription to a retained watch value until the scenario releases it"
        )
    )]
    pub(crate) async fn wait_while_relay_forwards_are_held(&self, domain: &DomainName) {
        self.inner
            .held_relay_reads
            .subscribe()
            .wait_for(|now| !now.hold_deliveries_of(domain))
            .await
            .assured("the injector keeps the publication sender for as long as it lives");
    }
}
