//! A request this node owes another member, sent until the member answers it.
//!
//! Layer: control plane.
//!
//! - **Owns.** How long an owed request is sent: until its member answers it, after a round that
//!   found the member out of the live set only once the member is live again, and never after
//!   committed membership drops the member or this node stops.
//! - **Depends on.** The interconnect's resend of a failed request when the member's link returns,
//!   which every round sends through, the live set the transport follows and the membership Raft
//!   committed.
//! - **Must not know.** What the request asks, or what its answer means.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::future::Future;

use nervix_consensus::Observer;
use nervix_interconnect::Transport;
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::CancellationToken;

/// What one round of sends of an owed request came to.
pub(super) enum Sent<A, F> {
    /// The member answered, whatever the answer says.
    Answered(A),
    /// The live set no longer lists the member, so nothing reaches it until it is live again.
    MemberOut,
    /// No later send can change the outcome: this node's transport stopped, or no later send avoids
    /// the failure.
    Ended(F),
}

/// What became of an owed request.
pub(super) enum Owed<A, F> {
    /// The member answered.
    Answered(A),
    /// Committed membership no longer lists the member, so it holds nothing the request could end.
    MemberLeft,
    /// No later send can change the outcome.
    Ended(F),
    /// This node stopped first.
    Stopped,
}

/// The presence of the member an owed request is addressed to.
pub(super) trait MemberPresence {
    /// Resolves once the live set lists the member again, at once when it does now.
    fn returned(&self) -> impl Future<Output = ()> + Send;

    /// Resolves once committed membership no longer lists the member, at once when it does not now.
    fn left(&self) -> impl Future<Output = ()> + Send;
}

/// A member's presence, as the transport's live set and this node's committed membership publish
/// it.
pub(super) struct CommittedMember<'a> {
    pub(super) node: &'a ClusterNodeName,
    pub(super) transport: &'a Transport,
    pub(super) consensus: &'a Observer,
}

impl MemberPresence for CommittedMember<'_> {
    fn returned(&self) -> impl Future<Output = ()> + Send {
        self.transport.target_returned(self.node)
    }

    async fn left(&self) {
        // Subscribed before the read, so a committed membership change after it wakes the wait.
        // The topology wakes on membership changes only, so an owed request costs nothing while
        // other entries apply.
        let mut topology = self.consensus.subscribe_topology();
        loop {
            // Read before the first yield, so a member that already left ends the request before
            // a round that starts beside this wait can send it.
            if !self.consensus.committed_membership_lists(self.node) {
                return;
            }
            nervix_primitives::task::consume_budget().await;
            if !topology.changed().await {
                // Consensus stopped with this node, whose stop ends the request.
                return std::future::pending().await;
            }
        }
    }
}

/// Sends an owed request, one round of `send` at a time, until its member answers it.
///
/// A round sends the request until the member answers it and resends it whenever the member's link
/// returns. A round that finds the member out of the live set ends, and the next one starts once the
/// member is live again. Committed membership dropping the member ends the request during a round
/// or a wait, and so does `stop`.
pub(super) async fn deliver<A, F, S, Fut>(
    presence: &impl MemberPresence,
    stop: &CancellationToken,
    mut send: S,
) -> Owed<A, F>
where
    S: FnMut() -> Fut,
    Fut: Future<Output = Sent<A, F>>,
{
    loop {
        nervix_primitives::task::consume_budget().await;
        let sent = nervix_primitives::select! {
            biased;
            _ = stop.cancelled() => return Owed::Stopped,
            () = presence.left() => return Owed::MemberLeft,
            sent = send() => sent,
        };
        match sent {
            Sent::Answered(answer) => return Owed::Answered(answer),
            Sent::Ended(failure) => return Owed::Ended(failure),
            Sent::MemberOut => {}
        }
        nervix_primitives::select! {
            biased;
            _ = stop.cancelled() => return Owed::Stopped,
            () = presence.left() => return Owed::MemberLeft,
            () = presence.returned() => {}
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "owed_request_shuttle_tests.rs"]
mod shuttle_tests;
