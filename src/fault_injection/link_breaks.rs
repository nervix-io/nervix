//! The interconnect links a scenario breaks under one request a node sends to a peer.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The link break a scenario arms under the next request of one kind sent to one
//!   node, and whether a sender took it and its link broke.
//! - **Depends on.** Typed node names and cancellation tokens.
//! - **Must not know.** How a transport closes a connection, or what the request asks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns scenario interconnect link breaks")
)]

use ahash::RandomState;
use nervix_models::ClusterNodeName;
use nervix_primitives::{collections::DashMap, sync::CancellationToken};

use super::FaultInjection;

/// The kind of request under which a scenario breaks a link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LinkBreakRequest {
    /// The check that a node sees a subscriber's interest.
    SubscriptionInterestVisibility,
    /// The delivery of a domain clock's progress to a node that follows it.
    DomainClockProgress,
    /// The return of a record's terminal acknowledgement to the node that registered it.
    RecordAcknowledgement,
    /// A node's report of its application progress to the leader it observes.
    ApplicationProgressReport,
    /// A planned move's request that a participant close its entity gate.
    EntityGateEngagement,
    /// The request that a participant end its hold of an entity gate.
    EntityGateRelease,
    /// A planned move's request that a participant confirm the state it prepared or still holds.
    OwnershipHandoffConfirmation,
}

/// One-shot link breaks under the next request of one kind sent to a node, each keeping whether a
/// sender took it and its link broke, so a scenario proves the break happened.
#[derive(Debug, Default)]
pub(super) struct LinkBreaks {
    breaks: DashMap<LinkBreakKey, LinkBreak, RandomState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LinkBreakKey {
    receiver: ClusterNodeName,
    request: LinkBreakRequest,
}

/// Whether a link break is still armed, or which sender took it: the sender's transport cancels
/// the token once the link broke.
#[derive(Debug, Clone)]
enum LinkBreak {
    Armed,
    Taken(CancellationToken),
}

impl FaultInjection {
    /// Breaks the link under the next `request` any node sends to `receiver`: the sender's
    /// transport closes the connection that request leased, before the request is sent.
    pub fn break_link_under_next(&self, receiver: ClusterNodeName, request: LinkBreakRequest) {
        self.inner
            .link_breaks
            .breaks
            .insert(LinkBreakKey { receiver, request }, LinkBreak::Armed);
    }

    /// Whether a sender took the link break armed for `request` to `receiver`, and its link broke.
    pub fn link_broke_under(&self, receiver: &ClusterNodeName, request: LinkBreakRequest) -> bool {
        let key = LinkBreakKey {
            receiver: receiver.clone(),
            request,
        };
        self.inner
            .link_breaks
            .breaks
            .get(&key)
            .is_some_and(|link_break| match &*link_break {
                LinkBreak::Armed => false,
                LinkBreak::Taken(broken) => broken.is_cancelled(),
            })
    }

    /// Takes the link break armed for `request` to `receiver` when one is still armed, and returns
    /// the token the sender's transport cancels once the link broke.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a sender takes the one link break a scenario armed under its next request",
            key = "one test receiver and request kind",
            bound = "one keyed write and a one-shot transition; no guard across await"
        )
    )]
    pub(crate) fn take_link_break(
        &self,
        receiver: &ClusterNodeName,
        request: LinkBreakRequest,
    ) -> Option<CancellationToken> {
        let key = LinkBreakKey {
            receiver: receiver.clone(),
            request,
        };
        let mut link_break = self.inner.link_breaks.breaks.get_mut(&key)?;
        let LinkBreak::Armed = *link_break else {
            return None;
        };
        let broken = CancellationToken::new();
        *link_break = LinkBreak::Taken(broken.clone());
        Some(broken)
    }
}
