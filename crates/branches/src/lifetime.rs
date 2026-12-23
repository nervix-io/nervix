//! The rule by which the state a processor branch keeps under its branch key follows the lifetimes
//! of that key.
//!
//! Layer: data plane.
//! - **Owns.** What a branch does with the state published under its branch key by a lifetime of
//!   that key: when the branch opens its state, when its partition has just created it, and when
//!   its partition removes it. A deduplicator's keys, a window's rows, an inferencer's carried
//!   tensors and the rows a reorderer holds follow this one rule.
//! - **Depends on.** The lifetime numbers a parametrizer partition gives its branches, in the order
//!   they begin.
//! - **Must not know.** What the state is, how it is encoded, persisted or replicated, or how a
//!   partition decides.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

/// The lifetime of a branch key that a processor branch, or state one published, belongs to.
///
/// A parametrizer partition numbers the lifetimes of its branches in the order they begin, so a
/// higher number began later. Unparametrized work has no lifetime, and neither has state that names
/// none, such as the record a withdrawn branch leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BranchLifetime {
    incarnation: Option<u64>,
}

/// How state published under a branch key stands to the branch that finds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishedLifetime {
    /// The branch's own lifetime published it.
    Own,
    /// A lifetime that began after the branch's published it, so the state belongs to that later
    /// branch. A unit restores such a branch when the list of branches it saved is older than the
    /// state the key's present branch saved.
    Later,
    /// Any other lifetime published it: one that has ended, or one that a partition which lost its
    /// list of branches numbered before it numbered them anew. Or the state names no lifetime.
    Other,
}

/// What a branch does with the state published under its branch key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateOpening {
    /// The state is the branch's own, and the branch continues from it.
    Continue,
    /// The state belongs to a later lifetime of the key. The branch starts empty and leaves the
    /// state as it is, for the branch it belongs to.
    Leave,
    /// Nothing of the state is the branch's. The branch starts empty and withdraws the state, so
    /// that nothing reads it as this branch's.
    Withdraw,
}

/// What a branch its partition removes does with the state published under its branch key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateRemoval {
    /// The state ends with the branch: it is the branch's own, or no live branch's.
    Withdraw,
    /// The state belongs to a later lifetime of the key, which lives on.
    Leave,
}

impl BranchLifetime {
    /// The lifetime numbered `incarnation`, or no lifetime.
    pub const fn new(incarnation: Option<u64>) -> Self {
        Self { incarnation }
    }

    /// The number of this lifetime, or `None` for no lifetime.
    pub const fn incarnation(self) -> Option<u64> {
        self.incarnation
    }

    /// How state that the lifetime `published` published stands to a branch of this lifetime.
    pub const fn sees(self, published: Self) -> PublishedLifetime {
        match (self.incarnation, published.incarnation) {
            (None, None) => PublishedLifetime::Own,
            (Some(own), Some(other)) if other == own => PublishedLifetime::Own,
            (Some(own), Some(other)) if other > own => PublishedLifetime::Later,
            _ => PublishedLifetime::Other,
        }
    }

    /// What a branch of this lifetime does with state that `published` published, when it opens
    /// its state as it starts, restored or created.
    pub const fn opening(self, published: Self) -> StateOpening {
        match self.sees(published) {
            PublishedLifetime::Own => StateOpening::Continue,
            PublishedLifetime::Later => StateOpening::Leave,
            PublishedLifetime::Other => StateOpening::Withdraw,
        }
    }

    /// What a branch of this lifetime does with state that `published` published, once its
    /// partition has just created it. Every other lifetime of its key has ended, so the state of
    /// any other lifetime is withdrawn, also under a higher number: a partition that lost its list
    /// of branches numbers them anew.
    pub const fn beginning(self, published: Self) -> StateOpening {
        match self.sees(published) {
            PublishedLifetime::Own => StateOpening::Continue,
            PublishedLifetime::Later | PublishedLifetime::Other => StateOpening::Withdraw,
        }
    }

    /// What a branch of this lifetime does with state that `published` published, as its
    /// partition removes it.
    pub const fn removal(self, published: Self) -> StateRemoval {
        match self.sees(published) {
            PublishedLifetime::Later => StateRemoval::Leave,
            PublishedLifetime::Own | PublishedLifetime::Other => StateRemoval::Withdraw,
        }
    }
}

#[cfg(kani)]
mod kani_proofs;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
