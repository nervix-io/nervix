//! When a branch has been idle for its `TTL`, and when a draining branch is drained.
//!
//! Layer: data plane.
//! - **Owns.** The two choices a partition's owner makes from what every node says it has in motion
//!   of a branch: whether the branch's `TTL` has passed, and whether a draining branch has nothing
//!   left to finish, so that it can be removed.
//! - **Depends on.** Domain timestamps.
//! - **Must not know.** How a node counts, how the nodes are asked, keys, tables or the registry.
//!
//! The nodes answer one after another while messages move between them, so one round of answers can
//! miss a message that left one node before it answered and reached another one after it had. Two
//! facts close that gap. A node says when it last finished something the branch had accepted, so a
//! message that was in motion as the round began either shows in the node that held it then, or was
//! finished there since. And a node says how often it has taken something of the branch: two
//! successive rounds in which no node had anything in motion, and none took anything between its
//! two answers, leave no moment between the rounds at which something was in motion anywhere.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::time::Duration;

use nervix_models::Timestamp;

/// What one node says it has in motion of a branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeWork {
    /// Whether the node has heard that the branch is draining, so that it starts nothing new in it.
    pub draining: bool,
    /// Whether something the branch accepted, or made of what it accepted, is in motion.
    pub accepted: bool,
    /// Whether something the branch made by itself is in motion.
    pub generated: bool,
    /// How often the node has taken something of the branch so far.
    pub taken: u64,
    /// When the node finished the last thing the branch had accepted. `None` when it never had any.
    pub finished_at: Option<Timestamp>,
}

impl NodeWork {
    /// What a node says about a branch it does not know: it has nothing of it in motion, and it has
    /// not heard that the branch is draining.
    pub const UNKNOWN: Self = Self {
        draining: false,
        accepted: false,
        generated: false,
        taken: 0,
        finished_at: None,
    };

    const fn is_idle(self) -> bool {
        !self.accepted && !self.generated
    }
}

/// What the owner does with a living branch that took no input for its `TTL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuietBranch {
    /// The branch had work in hand since. Its idle time counts from this moment.
    IdleSince(Timestamp),
    /// The branch was idle for its whole `TTL`, so it drains.
    Expired,
}

/// Decide at `now` about a living branch that took no input for `ttl`. `nodes` is what every node
/// said after `now` was read.
///
/// Work the branch made by itself does not count: it keeps no branch alive.
pub fn decide_quiet_branch(
    now: Timestamp,
    ttl: Duration,
    nodes: impl IntoIterator<Item = NodeWork>,
) -> QuietBranch {
    let mut finished_at = None;
    for node in nodes {
        if node.accepted {
            return QuietBranch::IdleSince(now);
        }
        finished_at = finished_at.max(node.finished_at);
    }
    match finished_at {
        Some(finished_at) if !idle_for(now, finished_at, ttl) => {
            QuietBranch::IdleSince(finished_at)
        }
        Some(_) | None => QuietBranch::Expired,
    }
}

/// What the owner does with a draining branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainingBranch {
    /// Nothing of the branch is in motion on any node, and nothing starts in it any more. The owner
    /// removes it.
    Drained,
    /// A node still finishes something, and says so once it has.
    Finishing,
    /// No node had anything in motion when it was asked, but something can have passed between
    /// them. The owner asks again.
    Moving,
    /// A node has not heard that the branch is draining, so something new can still start there.
    Unheard,
}

/// What one node said about a draining branch in the last round, and in the round before it unless
/// the branch was not asked about then.
#[derive(Debug, Clone, Copy)]
pub struct NodeRounds {
    pub before: Option<NodeWork>,
    pub now: NodeWork,
}

impl NodeRounds {
    /// Whether nothing was in motion on this node from its answer before to this one.
    fn stayed_idle(self) -> bool {
        self.now.is_idle()
            && self
                .before
                .is_some_and(|before| before.is_idle() && before.taken == self.now.taken)
    }
}

/// Decide about a draining branch from what every node said in two successive rounds, the last of
/// which began after each node had answered in the one before.
pub fn decide_draining_branch(nodes: impl IntoIterator<Item = NodeRounds>) -> DrainingBranch {
    let mut finishing = false;
    let mut stayed_idle = true;
    for node in nodes {
        if !node.now.draining {
            return DrainingBranch::Unheard;
        }
        finishing |= !node.now.is_idle();
        stayed_idle &= node.stayed_idle();
    }
    if finishing {
        DrainingBranch::Finishing
    } else if stayed_idle {
        DrainingBranch::Drained
    } else {
        DrainingBranch::Moving
    }
}

/// Whether something that has been idle since `since` was so for at least `max_idle` at `now`.
pub(crate) fn idle_for(now: Timestamp, since: Timestamp, max_idle: Duration) -> bool {
    now.duration_since(since)
        .is_some_and(|idle| idle >= max_idle)
}

#[cfg(kani)]
mod kani_proofs;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
