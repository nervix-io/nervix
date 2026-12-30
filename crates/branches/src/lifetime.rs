//! The rule by which the state a processor branch keeps under its branch key follows the lifetimes
//! of that key, and the numbers those lifetimes begin with.
//!
//! Layer: data plane.
//! - **Owns.** What a branch does with the state published under its branch key by a lifetime of
//!   that key: when the branch opens its state, when its partition has just created it, and when
//!   its partition removes it. A deduplicator's keys, a window's rows, an inferencer's carried
//!   tensors, the rows a reorderer holds and a correlator's waiting records follow this one rule.
//!   Which numbers the lifetimes that begin during a change of the partition count take, so that a
//!   number tells them from the lifetimes that partitions hand on to each other.
//! - **Depends on.** The lifetime numbers a parametrizer partition gives its branches, in the order
//!   they begin, and the partition epoch's number.
//! - **Must not know.** What the state is, how it is encoded, persisted or replicated, or how a
//!   partition decides.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use meticulous::OptionExt as _;
use nervix_models::{InheritedCopyStanding, PartitionEpochNumber};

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

/// The numbers of the lifetimes that begin in one partition epoch, in a partition that numbers them
/// by its epoch.
///
/// While the external partitions a parametrizer inherits change, records of one key can reach two of
/// its partitions. One of them goes on with the key's branch, in the lifetime it has, and the other
/// begins a branch of its own. Each partition counts its lifetimes by itself, so the plain counts
/// would tell neither which of the two branches is the older one nor even that they are two. A
/// lifetime that begins during the change is therefore numbered above every number an earlier epoch
/// gave.
///
/// A partition counts one number for each activity it records, so an epoch has room for 2^48 of
/// them: 89 years at 100,000 a second. That leaves numbers for 2^16 epochs. A parametrizer whose
/// count changed more often than that begins its lifetimes in the numbers of the last one, where
/// they no longer stand out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochLifetimes {
    first: u64,
}

/// How many numbers each partition epoch has for its lifetimes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a stored list of branches, and every table made from it, keeps lifetimes \
                  numbered by this step, so another step would read their epochs wrongly"
    )
)]
const LIFETIMES_PER_EPOCH: u64 = 1 << 48;

/// How many epochs after the first one have numbers of their own.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the epochs whose numbers fit a u64 beside LIFETIMES_PER_EPOCH numbers of the \
                  last one"
    )
)]
const NUMBERED_EPOCHS: u64 = u64::MAX / LIFETIMES_PER_EPOCH;

impl EpochLifetimes {
    /// The numbers of the lifetimes that begin in `epoch`.
    pub fn of(epoch: PartitionEpochNumber) -> Self {
        let earlier = epoch
            .get()
            .checked_sub(1)
            .verified("the first partition epoch is numbered one");
        let first = earlier
            .min(NUMBERED_EPOCHS)
            .checked_mul(LIFETIMES_PER_EPOCH)
            .verified("the numbers of the last numbered epoch begin within a u64");
        Self { first }
    }

    /// The lowest of these numbers.
    pub const fn first(self) -> u64 {
        self.first
    }

    /// Whether the lifetime numbered `incarnation` began in this epoch. A lifetime from before it,
    /// whichever partition goes on with it, has a lower number.
    pub const fn include(self, incarnation: u64) -> bool {
        incarnation >= self.first
    }
}

/// How a unit came to hold a branch key in `origin_epoch`, given its lifetime number `incarnation`
/// and the epoch `claimed_in` in which this unit last took the key over from another partition.
///
/// Within one epoch:
/// - a key claimed during that epoch has standing [`InheritedCopyStanding::Claimed`];
/// - a key whose lifetime began during that epoch has standing [`InheritedCopyStanding::Begun`];
/// - any other copy (confirmed in place from an earlier epoch, including one claimed in an earlier
///   epoch) has standing [`InheritedCopyStanding::Retained`].
pub fn inherited_copy_standing(
    origin_epoch: Option<PartitionEpochNumber>,
    incarnation: u64,
    claimed_in: Option<PartitionEpochNumber>,
) -> InheritedCopyStanding {
    let Some(epoch) = origin_epoch else {
        return InheritedCopyStanding::Retained;
    };
    if claimed_in == Some(epoch) {
        return InheritedCopyStanding::Claimed;
    }
    if EpochLifetimes::of(epoch).include(incarnation) {
        InheritedCopyStanding::Begun
    } else {
        InheritedCopyStanding::Retained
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
