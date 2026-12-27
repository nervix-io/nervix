//! A leader's refusal of a relocation's schedule commit, for public relocation scenarios.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The domain-scoped, one-shot refusal of the next relocation commit, what the refusal
//!   reports, and the record of whether it was delivered.
//! - **Depends on.** Vocabulary identities.
//! - **Must not know.** Relocation planning, ownership handoffs, consensus or command recovery.

use nervix_models::DomainName;

use super::FaultInjection;

/// Whether the refusal armed for a domain's next relocation commit has reached that commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelocationCommitRefusal {
    Armed(RelocationCommitFailure),
    Delivered,
}

/// What the leader reports when it refuses a relocation's schedule commit in a test build.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RelocationCommitFailure {
    /// A leader whose lease lapsed refuses the write before appending it, and names no leader.
    LapsedLease,
    /// The leader lost what became of the write, as when its Raft write fails: the write may be in
    /// the log, so the move stays recorded and its hold lasts until the move ends.
    OutcomeLost,
}

impl FaultInjection {
    /// Makes the leader refuse the next relocation commit in `domain` the way a leader whose lease
    /// lapsed refuses a write: before appending it, and without naming a leader.
    pub fn refuse_next_relocation_commit(&self, domain: DomainName) {
        self.inner.refused_relocation_commits.insert(
            domain,
            RelocationCommitRefusal::Armed(RelocationCommitFailure::LapsedLease),
        );
    }

    /// Makes the leader lose what became of the next relocation commit in `domain`, as when its
    /// Raft write fails, without writing it: the relocation cannot tell whether its schedule is in
    /// the log, so the move stays recorded and its hold lasts until the move ends.
    pub fn lose_next_relocation_commit_outcome(&self, domain: DomainName) {
        self.inner.refused_relocation_commits.insert(
            domain,
            RelocationCommitRefusal::Armed(RelocationCommitFailure::OutcomeLost),
        );
    }

    /// Whether the refusal armed for `domain`'s next relocation commit was delivered.
    pub fn relocation_commit_refusal_delivered(&self, domain: &DomainName) -> bool {
        let Some(refusal) = self.inner.refused_relocation_commits.get(domain) else {
            return false;
        };
        *refusal == RelocationCommitRefusal::Delivered
    }

    /// Delivers the refusal armed for `domain`'s next relocation commit once, records that it was
    /// delivered, and answers what the refusal reports.
    pub(crate) fn take_relocation_commit_refusal(
        &self,
        domain: &DomainName,
    ) -> Option<RelocationCommitFailure> {
        let mut refusal = self.inner.refused_relocation_commits.get_mut(domain)?;
        let RelocationCommitRefusal::Armed(failure) = *refusal else {
            return None;
        };
        *refusal = RelocationCommitRefusal::Delivered;
        Some(failure)
    }
}
