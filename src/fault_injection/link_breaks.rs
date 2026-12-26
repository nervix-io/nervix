//! The interconnect links a scenario breaks under one request a node sends to a peer.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The link breaks a scenario arms under the next requests of one kind sent to one
//!   node, before a request leaves or while its answer arrives, and whether senders took them and
//!   their links broke.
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

/// The kind of request under which a scenario breaks a link: before a request is sent, and once a
/// part of it has arrived for a fetch, whose answer is a stream.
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
    /// The fetch of a copy a node keeps of what a graph node remembers, as a replica does.
    StateCopy,
    /// The fetch of what a graph node remembers of a key that moves to another partition.
    MovedKeyState,
}

/// Link breaks under the next requests of one kind sent to a node, each for one request, keeping
/// whether a sender took it and its link broke, so a scenario proves the breaks happened.
#[derive(Debug, Default)]
pub(super) struct LinkBreaks {
    breaks: DashMap<LinkBreakKey, ArmedLinkBreaks, RandomState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LinkBreakKey {
    receiver: ClusterNodeName,
    request: LinkBreakRequest,
}

/// The link breaks a scenario armed for one node and request kind.
#[derive(Debug)]
struct ArmedLinkBreaks {
    /// How many no sender has taken yet.
    waiting: usize,
    /// The ones senders took, each cancelled once its link broke.
    taken: Vec<CancellationToken>,
}

impl ArmedLinkBreaks {
    /// How many links broke so far.
    fn broken(&self) -> usize {
        self.taken
            .iter()
            .filter(|broken| broken.is_cancelled())
            .count()
    }
}

impl FaultInjection {
    /// Breaks the link under the next `request` any node sends to `receiver`: the sender's
    /// transport closes the connection that request leased, before the request is sent, or once
    /// the first chunk of a fetch has arrived.
    pub fn break_link_under_next(&self, receiver: ClusterNodeName, request: LinkBreakRequest) {
        self.break_link_under_each_of_next(receiver, request, 1);
    }

    /// Breaks the link under each of the next `count` requests of kind `request` to `receiver`, as
    /// [`Self::break_link_under_next`] does under one.
    pub fn break_link_under_each_of_next(
        &self,
        receiver: ClusterNodeName,
        request: LinkBreakRequest,
        count: usize,
    ) {
        self.inner.link_breaks.breaks.insert(
            LinkBreakKey { receiver, request },
            ArmedLinkBreaks {
                waiting: count,
                taken: Vec::new(),
            },
        );
    }

    /// Whether a sender took the link break armed for `request` to `receiver`, and its link broke.
    pub fn link_broke_under(&self, receiver: &ClusterNodeName, request: LinkBreakRequest) -> bool {
        self.links_broken_under(receiver, request) > 0
    }

    /// Under how many requests of kind `request` to `receiver` links broke since the scenario
    /// armed them.
    pub fn links_broken_under(
        &self,
        receiver: &ClusterNodeName,
        request: LinkBreakRequest,
    ) -> usize {
        let key = LinkBreakKey {
            receiver: receiver.clone(),
            request,
        };
        match self.inner.link_breaks.breaks.get(&key) {
            Some(armed) => armed.broken(),
            None => 0,
        }
    }

    /// Takes a link break armed for `request` to `receiver` when one is left, and returns the token
    /// to cancel once the link broke.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a sender takes one link break a scenario armed under its next requests",
            key = "one test receiver and request kind",
            bound = "one keyed write per armed break; no guard across await"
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
        let mut armed = self.inner.link_breaks.breaks.get_mut(&key)?;
        armed.waiting = armed.waiting.checked_sub(1)?;
        let broken = CancellationToken::new();
        armed.taken.push(broken.clone());
        Some(broken)
    }
}
