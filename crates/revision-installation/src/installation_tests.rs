//! The revisions one node admits and what it still has to do for each.
//!
//! Layer: test harness.
//!
//! - **Owns.** One example of each step an installation takes. The registered proofs own every short
//!   sequence of them at full width.
//! - **Depends on.** The production installation record.
//! - **Must not know.** Domains, routes or the runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

fn completed(revision: u64) -> RevisionInstallation {
    let mut installation = RevisionInstallation::default();
    let Some(pass) = installation.begin(revision) else {
        unreachable!("a node that installed nothing admits every revision");
    };
    pass.complete();
    installation
}

fn prepared(revision: u64) -> RevisionInstallation {
    let mut installation = RevisionInstallation::default();
    let Some(pass) = installation.begin(revision) else {
        unreachable!("a node that installed nothing admits every revision");
    };
    pass.prepare();
    installation
}

/// A node that installed nothing takes whatever revision comes first, and the largest one a
/// revision can be still suppresses every revision after it.
#[test]
fn the_first_revision_is_admitted_whatever_its_number() {
    for first in [0, 1, u64::MAX] {
        assert!(RevisionInstallation::default().admits(first));
        let installation = completed(first);
        assert!(!installation.admits(first));
        assert!(!installation.admits(0));
    }
}

#[test]
fn a_completed_revision_admits_only_a_newer_one() {
    let mut installation = completed(7);
    assert!(!installation.admits(6));
    assert!(!installation.admits(7));
    assert!(installation.begin(7).is_none());
    assert!(installation.admits(8));
    assert_eq!(installation.outstanding(6), Outstanding::Nothing);
    assert_eq!(installation.outstanding(7), Outstanding::Nothing);
    assert_eq!(installation.outstanding(8), Outstanding::Installation);
}

/// The hostnames of a prepared revision may be switched, and the revision is installed again to
/// complete it.
#[test]
fn a_prepared_revision_may_switch_and_is_installed_again() {
    let mut installation = prepared(7);
    assert_eq!(installation.outstanding(6), Outstanding::Nothing);
    assert_eq!(installation.outstanding(7), Outstanding::Switch);
    assert_eq!(installation.outstanding(8), Outstanding::Installation);
    assert!(!installation.admits(6));

    let Some(pass) = installation.begin(7) else {
        unreachable!("hostnames of the installed revision still wait");
    };
    pass.complete();
    assert_eq!(installation.outstanding(7), Outstanding::Nothing);
    assert!(!installation.admits(7));
}

/// A pass that fails may have changed the domains the hostnames were prepared from, so they wait
/// for the next pass that finishes, whichever revision failed. The revision before the failed one
/// stays the installed one.
#[test]
fn a_failed_pass_records_nothing_and_ends_what_was_prepared() {
    for failed in [7, 9] {
        let mut installation = prepared(7);
        assert!(installation.begin(failed).is_some());
        assert_eq!(installation.outstanding(7), Outstanding::Installation);
        assert_eq!(installation.outstanding(failed), Outstanding::Installation);
        assert!(installation.admits(7));
        assert!(installation.admits(failed));
    }

    let mut installation = completed(7);
    assert!(installation.begin(9).is_some());
    assert!(!installation.admits(7));
    assert!(installation.admits(8));
    assert_eq!(installation.outstanding(7), Outstanding::Nothing);
}

/// A refused revision is no pass, so it leaves what is prepared as it is.
#[test]
fn a_refused_revision_leaves_what_is_prepared() {
    let mut installation = prepared(7);
    assert!(installation.begin(6).is_none());
    assert_eq!(installation.outstanding(7), Outstanding::Switch);
}
