//! Forced domain drain timeout qualification.
//!
//! Layer: test harness, outside the product layer order.
//! Owns: which drains of a paused domain one armed forced timeout refuses, and when it ends.
//! Depends on: the host's fault controls, vocabulary identities and the durable mutation owner.
//! Must not know: domain pauses, transactions, command recovery or the runtime.

use meticulous::ResultExt as _;
use nervix_consensus::DomainMutationOwner;
use nervix_models::DomainName;

use super::FaultInjection;

fn domain(name: &str) -> DomainName {
    DomainName::parse(name).assured("the test domain is a valid literal name")
}

fn transaction(id: &str) -> DomainMutationOwner {
    DomainMutationOwner::transaction(id.to_string())
}

#[test]
fn a_forced_drain_timeout_refuses_its_domain_whenever_its_execution_drains_it_again() {
    let faults = FaultInjection::default();
    let altered = domain("altered");
    let commit = transaction("commit");
    let later = transaction("later");
    faults.force_next_domain_drain_timeout(altered.clone());
    assert!(faults.domain_drain_timeout_is_forced(&altered));

    assert!(faults.take_forced_domain_drain_timeout(&altered, Some(&commit)));
    // Its refusal was never recorded, so a new leader runs the transaction again, adopts its pause
    // and meets the same refusal.
    assert!(faults.take_forced_domain_drain_timeout(&altered, Some(&commit)));
    assert!(faults.domain_drain_timeout_is_forced(&altered));

    // Another execution owns the domain once the refused one reached its terminal outcome.
    assert!(!faults.take_forced_domain_drain_timeout(&altered, Some(&later)));
    assert!(!faults.domain_drain_timeout_is_forced(&altered));
    assert!(!faults.take_forced_domain_drain_timeout(&altered, Some(&commit)));
}

#[test]
fn a_forced_drain_timeout_ends_once_no_execution_owns_its_domain() {
    let faults = FaultInjection::default();
    let altered = domain("altered");
    let commit = transaction("commit");
    faults.force_next_domain_drain_timeout(altered.clone());
    assert!(faults.take_forced_domain_drain_timeout(&altered, Some(&commit)));

    assert!(!faults.take_forced_domain_drain_timeout(&altered, None));
    assert!(!faults.domain_drain_timeout_is_forced(&altered));
    assert!(!faults.take_forced_domain_drain_timeout(&altered, Some(&commit)));
}

#[test]
fn a_forced_drain_timeout_refuses_a_drain_no_execution_owns_once() {
    let faults = FaultInjection::default();
    let drained = domain("drained");
    let later = transaction("later");
    faults.force_next_domain_drain_timeout(drained.clone());

    assert!(faults.take_forced_domain_drain_timeout(&drained, None));
    assert!(!faults.domain_drain_timeout_is_forced(&drained));
    assert!(!faults.take_forced_domain_drain_timeout(&drained, None));
    assert!(!faults.take_forced_domain_drain_timeout(&drained, Some(&later)));
}

#[test]
fn a_forced_drain_timeout_refuses_only_its_own_domain() {
    let faults = FaultInjection::default();
    let altered = domain("altered");
    let unrelated = domain("unrelated");
    let commit = transaction("commit");
    faults.force_next_domain_drain_timeout(altered.clone());

    assert!(!faults.domain_drain_timeout_is_forced(&unrelated));
    assert!(!faults.take_forced_domain_drain_timeout(&unrelated, Some(&commit)));
    assert!(faults.take_forced_domain_drain_timeout(&altered, Some(&commit)));
}
