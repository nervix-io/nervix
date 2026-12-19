//! The rounds of one wait for a committed change: the barriers the wait runs again, at once, after a
//! round whose barriers waited out their whole budget, while this node leads.
//!
//! Layer: control plane.
//!
//! - **Owns.** When a wait for a committed change ends and when it begins its next round: a round
//!   that ended the wait ends it, a round whose barriers spent their budget is followed at once by
//!   the next, and the wait ends without another round once this node no longer leads.
//! - **Depends on.** The leader this node observes.
//! - **Must not know.** What a round's barriers wait for or how they wait, sessions or transports.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::future::Future;

use nervix_consensus::Observer;
use nervix_models::ClusterNodeName;

/// How one round of a wait for a committed change ended.
pub(in crate::application) enum Round<T> {
    /// The round ended the wait with `T`: the change completed, or failed in a way no further
    /// round waits out.
    Ended(T),
    /// A barrier of the round waited out its whole budget while a live node was still short of the
    /// change. The next round begins at once and its own barriers do the waiting, woken by what
    /// they wait for: no pause runs between two rounds.
    BudgetSpent,
}

/// How a wait for a committed change that ran in rounds ended.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::application) enum Rounds<T> {
    /// A round ended the wait with `T`.
    Ended(T),
    /// This node did not lead when the wait read the leader before a round. Carries the leader it
    /// observed instead, absent while it knew none. The change stays committed: the leader that
    /// resumes it waits for it.
    NotLeading(Option<ClusterNodeName>),
}

/// Whether a wait in rounds reads the leader before its first round as well as before every later
/// one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum FirstRound {
    /// The wait reads the leader before every round, the first one included.
    AfterLeaderRead,
    /// The first round runs whatever leadership this node observes; the wait reads the leader
    /// before every later round.
    Unconditional,
}

/// The leader this node observes, which a wait in rounds reads before a round.
pub(in crate::application) trait CurrentLeader: Send + Sync {
    /// The leader this node observes now, absent while it knows none.
    fn current_leader(&self) -> impl Future<Output = Option<ClusterNodeName>> + Send;

    /// The name of this node.
    fn local_node_id(&self) -> &ClusterNodeName;
}

impl CurrentLeader for Observer {
    fn current_leader(&self) -> impl Future<Output = Option<ClusterNodeName>> + Send {
        Observer::current_leader(self)
    }

    fn local_node_id(&self) -> &ClusterNodeName {
        Observer::local_node_id(self)
    }
}

/// One wait for a committed change, run in rounds of barriers while this node leads.
pub(in crate::application) struct CompletionRounds<'a, L> {
    leader: &'a L,
    first: FirstRound,
}

impl<'a, L: CurrentLeader> CompletionRounds<'a, L> {
    /// A wait that reads `leader` before every round, or before every round after the first when
    /// `first` says the first one runs unconditionally.
    pub(in crate::application) fn new(leader: &'a L, first: FirstRound) -> Self {
        Self { leader, first }
    }

    /// Runs `round` until a round ends the wait, or until this node no longer leads when the wait
    /// reads the leader before a round. A round whose barriers spent their budget is followed at
    /// once by the next. A round reports a spent budget only after one of its barriers waited until
    /// its deadline, so the rounds of one wait are paced by that budget and never begin again at
    /// once, and a node that catches up while the wait is between two rounds is seen by the next
    /// round's first read.
    pub(in crate::application) async fn run<R, F, T>(self, mut round: R) -> Rounds<T>
    where
        R: FnMut() -> F,
        F: Future<Output = Round<T>>,
    {
        let mut reads_leader = matches!(self.first, FirstRound::AfterLeaderRead);
        loop {
            nervix_primitives::task::consume_budget().await;
            if reads_leader {
                let observed = self.leader.current_leader().await;
                if observed.as_ref() != Some(self.leader.local_node_id()) {
                    return Rounds::NotLeading(observed);
                }
            }
            reads_leader = true;
            match round().await {
                Round::Ended(value) => return Rounds::Ended(value),
                Round::BudgetSpent => {}
            }
        }
    }
}
