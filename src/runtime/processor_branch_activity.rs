//! What a processor unit's lifecycle records of the input its branches take.
//!
//! Layer: data plane.
//!
//! - **Owns.** When a branch of a processor unit last took input, the key that input carried, and
//!   the revision of the unit's branch lifecycle.
//! - **Depends on.** Branch keys and domain time.
//! - **Must not know.** How a branch is found, who decides that it goes on, or who stores a
//!   lifecycle.
//!
//! A branch's own task takes the branch's input and records it here, while the unit reads the
//! records of all its branches to store them as one lifecycle. The revision orders the lifecycles a
//! unit stores. A record changes and the revision advances in one step under the record's lock, and
//! a lifecycle reads the revision before it reads the records. So a stored lifecycle holds every
//! input its revision counts, and a later input always leads to a later revision.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a processor's branch records every batch it takes"
    )
)]

use nervix_primitives::sync::{
    atomic::{AtomicU64, Ordering},
    blocking,
};

use super::*;

#[cfg(all(test, feature = "shuttle"))]
#[path = "processor_branch_activity_shuttle_tests.rs"]
mod shuttle_tests;

/// The revision of a processor unit's branch lifecycle, which its replicas order lifecycles by. It
/// advances whenever a branch enters or leaves the unit or takes input.
#[derive(Debug, Clone)]
pub(super) struct LifecycleRevision(Arc<AtomicU64>);

impl LifecycleRevision {
    /// The revision of a unit that has no branch yet.
    pub(super) fn begin() -> Self {
        Self(Arc::new(AtomicU64::new(0)))
    }

    /// The revision a lifecycle read from here on holds at least.
    pub(super) fn current(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    /// Counts one change of the lifecycle, and answers the first revision that holds it.
    pub(super) fn advance(&self) -> u64 {
        self.0
            .fetch_add(1, Ordering::AcqRel)
            .checked_add(1)
            .assured("a unit changes its branch lifecycle fewer than 2^64 times")
    }

    /// Counts that the lifetime `latest` entered the unit, and answers the first revision that holds
    /// it. That revision is later than the lifetime itself, which a handoff checks before it
    /// restores the branch.
    pub(super) fn advance_past(&self, latest: u64) -> u64 {
        self.0.fetch_max(latest, Ordering::AcqRel);
        self.advance()
    }

    /// Goes on from `revision`, that of the stored lifecycle the unit restored its branches from.
    pub(super) fn go_on_from(&self, revision: u64) {
        self.0.store(revision, Ordering::Release);
    }
}

/// The latest input one branch of a processor unit took.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LatestInput {
    /// The branch's key as that input carried it, with the external origin it had by then.
    pub(super) key: Option<BranchKey>,
    /// When the branch took it. A branch without any input yet counts from its creation.
    pub(super) at: Timestamp,
}

/// The record of the latest input one branch of a processor unit took. The branch's task keeps it
/// current, and the unit reads it.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one branch of one processor unit",
        bound = "replacing one key and one instant; no guard crosses an await",
        reason = "the branch's task records its input while its unit reads the record"
    )
)]
pub(in crate::runtime) struct BranchActivity {
    latest: blocking::Mutex<LatestInput>,
    /// The revision of the unit's lifecycle, which every branch of the unit advances.
    revision: LifecycleRevision,
}

impl BranchActivity {
    /// The record of the branch `key`, which counts as active from `at` on. That the branch entered
    /// its unit is for whoever installs it to count.
    pub(super) fn begin(
        key: Option<BranchKey>,
        at: Timestamp,
        revision: &LifecycleRevision,
    ) -> Arc<Self> {
        Arc::new(Self {
            latest: blocking::Mutex::new(LatestInput { key, at }),
            revision: revision.clone(),
        })
    }

    /// Records that the branch took input at `at`, which carried `key`. The branch goes on under
    /// that key when the input names a newer external origin than the one before.
    pub(super) fn record(&self, key: &Option<BranchKey>, at: Timestamp) {
        let mut latest = self.latest.lock();
        if BranchKey::replaces_origin(&latest.key, key) {
            latest.key = key.clone();
        }
        latest.at = at;
        self.revision.advance();
    }

    /// Keeps the inherited origin `key` carries, unless the branch already carries a newer
    /// partition epoch's origin.
    pub(super) fn follow_origin(&self, key: &Option<BranchKey>) {
        let mut latest = self.latest.lock();
        if BranchKey::replaces_origin(&latest.key, key) {
            latest.key = key.clone();
            self.revision.advance();
        }
    }

    /// Counts the branch as active at `at` without any input, as the release of its state does.
    pub(super) fn touch(&self, at: Timestamp) {
        let mut latest = self.latest.lock();
        latest.at = at;
        self.revision.advance();
    }

    pub(super) fn latest(&self) -> LatestInput {
        self.latest.lock().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tenant(name: &str) -> Option<BranchKey> {
        string_branch_key("tenant", name)
    }

    fn at(nanos: i64) -> Timestamp {
        Timestamp::from_unix_nanos(nanos)
    }

    /// Every input of a branch is a change of its unit's lifecycle, whichever branch took it.
    #[test]
    fn every_input_leads_to_a_later_revision() {
        let revision = LifecycleRevision::begin();
        let acme = BranchActivity::begin(tenant("acme"), at(1), &revision);
        let globex = BranchActivity::begin(tenant("globex"), at(1), &revision);
        assert_eq!(revision.current(), 0, "whoever installs a branch counts it");

        acme.record(&tenant("acme"), at(2));
        let first = revision.current();
        globex.record(&tenant("globex"), at(3));

        assert!(first > 0);
        assert!(revision.current() > first);
        assert_eq!(acme.latest().at, at(2));
        assert_eq!(globex.latest().at, at(3));
    }

    /// The revision that holds a lifetime is later than the lifetime, whether the partition's
    /// lifetimes run ahead of the unit's revision or behind it.
    #[test]
    fn a_lifetime_that_enters_is_held_by_a_later_revision() {
        let revision = LifecycleRevision::begin();
        assert_eq!(revision.advance_past(41), 42);
        assert_eq!(revision.advance_past(3), 43);
        assert_eq!(revision.current(), 43);
    }

    /// A unit goes on from the revision it restored, so what it changes next is later than every
    /// lifecycle stored before.
    #[test]
    fn a_restored_unit_goes_on_from_the_stored_revision() {
        let revision = LifecycleRevision::begin();
        let acme = BranchActivity::begin(tenant("acme"), at(1), &revision);
        revision.go_on_from(17);
        acme.touch(at(5));
        assert_eq!(revision.current(), 18);
        assert_eq!(acme.latest().at, at(5));
    }
}
