//! The final release of a committed move's holds, as a cluster scenario controls and observes it.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The pause between activation and release, and the release events a scenario observes.
//! - **Depends on.** The shared pause owner, watch channels and vocabulary identities.
//! - **Must not know.** How a node judges membership or when a hold may end.

use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use nervix_models::{ClusterNodeName, DomainName};

use super::{CommandPausePoint, FaultInjection};

#[derive(Debug)]
pub(super) struct ObservedRelease {
    domain: DomainName,
    node: ClusterNodeName,
    events: BTreeSet<OwnershipHandoffReleaseEvent>,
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
                observed.events.insert(event)
            });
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
