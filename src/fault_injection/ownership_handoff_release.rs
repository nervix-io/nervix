//! The final release of a committed move's holds, as a cluster scenario controls and observes it.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The pause between activation and release, and the release events a scenario observes.
//! - **Depends on.** The shared pause owner, watch channels and vocabulary identities.
//! - **Must not know.** How a node judges membership or when a hold may end.

use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{ClusterNodeName, DomainName};

use super::{CommandPausePoint, FaultInjection};

#[derive(Debug)]
pub(super) struct ObservedRelease {
    domain: DomainName,
    node: ClusterNodeName,
    events: BTreeSet<OwnershipHandoffReleaseEvent>,
    /// The release requests sent to the node that went unanswered since observation began.
    unanswered: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum OwnershipHandoffReleaseEvent {
    RetryUnanswered,
    ParticipantLeft,
    HoldEnded,
}

impl FaultInjection {
    /// Holds the next planned move after its destination activates and before releasing its holds.
    pub fn pause_ownership_handoff_release(&self, domain: DomainName) {
        self.arm_command_pause(CommandPausePoint::OwnershipHandoffRelease(domain));
    }

    pub async fn wait_for_ownership_handoff_release_pause(&self, domain: &DomainName) {
        self.wait_for_command_pause(&CommandPausePoint::OwnershipHandoffRelease(domain.clone()))
            .await;
    }

    pub fn release_ownership_handoff_release_pause(&self, domain: &DomainName) {
        self.release_command_pause(&CommandPausePoint::OwnershipHandoffRelease(domain.clone()));
    }

    pub(crate) async fn pause_ownership_handoff_release_if_armed(&self, domain: &DomainName) {
        self.pause_command_if_armed(CommandPausePoint::OwnershipHandoffRelease(domain.clone()))
            .await;
    }

    pub fn observe_ownership_handoff_release(&self, domain: DomainName, node: ClusterNodeName) {
        self.inner
            .ownership_handoff_release
            .send_replace(Some(ObservedRelease {
                domain,
                node,
                events: BTreeSet::new(),
                unanswered: 0,
            }));
    }

    pub(crate) fn record_ownership_handoff_release(
        &self,
        domain: &DomainName,
        node: &ClusterNodeName,
        event: OwnershipHandoffReleaseEvent,
    ) {
        self.inner
            .ownership_handoff_release
            .send_if_modified(|observed| {
                let Some(observed) = observed else {
                    return false;
                };
                if &observed.domain != domain || &observed.node != node {
                    return false;
                }
                if event == OwnershipHandoffReleaseEvent::RetryUnanswered {
                    observed.unanswered = observed
                        .unanswered
                        .checked_add(1)
                        .assured("a scenario observes far fewer than u64::MAX release requests");
                }
                observed.events.insert(event)
            });
    }

    /// How many release requests sent to the observed node went unanswered since observation began,
    /// when the observed release is `domain`'s on `node`.
    pub fn ownership_handoff_release_unanswered(
        &self,
        domain: &DomainName,
        node: &ClusterNodeName,
    ) -> u64 {
        let observed = self.inner.ownership_handoff_release.borrow();
        let Some(observed) = observed.as_ref() else {
            return 0;
        };
        if &observed.domain != domain || &observed.node != node {
            return 0;
        }
        observed.unanswered
    }

    pub async fn wait_for_ownership_handoff_release(
        &self,
        domain: &DomainName,
        node: &ClusterNodeName,
        event: OwnershipHandoffReleaseEvent,
    ) {
        let mut release = self.inner.ownership_handoff_release.subscribe();
        drop(
            release
                .wait_for(|observed| {
                    let Some(observed) = observed else {
                        return false;
                    };
                    &observed.domain == domain
                        && &observed.node == node
                        && observed.events.contains(&event)
                })
                .await
                .assured("the injector retains the event sender until the scenario ends"),
        );
    }
}
