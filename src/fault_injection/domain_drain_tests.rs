//! Forced domain drain timeout qualification.
//!
//! Layer: test harness, outside the product layer order.
//! Owns: which drains of a paused domain one armed forced timeout refuses, and when it ends.
//! Depends on: the host's fault controls, vocabulary identities and the durable mutation owner.
//! Must not know: domain pauses, transactions, command recovery or the runtime.

use meticulous::ResultExt as _;
use nervix_consensus::DomainMutationOwner;
use nervix_models::DomainName;

use super::{FaultInjection, PausedDomainDrain};

fn domain(name: &str) -> DomainName {
    DomainName::parse(name).assured("the test domain is a valid literal name")
}

fn transaction(id: &str) -> DomainMutationOwner {
    DomainMutationOwner::transaction(id.to_string())
}

#[test]
fn a_forced_drain_timeout_refuses_its_step_whenever_the_step_runs_again() {
    let faults = FaultInjection::default();
    let altered = domain("altered");
    let commit = transaction("commit");
    let later = transaction("later");
    let step = PausedDomainDrain::BeforeStep;
    faults.force_next_domain_drain_timeout(altered.clone());
    assert!(faults.domain_drain_timeout_is_forced(&altered));

    assert!(faults.take_forced_domain_drain_timeout(&altered, Some(&commit), step));
    // Its refusal was never recorded, so a new leader runs the step again and meets it too.
    assert!(faults.take_forced_domain_drain_timeout(&altered, Some(&commit), step));
    assert!(faults.domain_drain_timeout_is_forced(&altered));

    // Another execution owns the domain once the refused one reached its terminal outcome.
    assert!(!faults.take_forced_domain_drain_timeout(&altered, Some(&later), step));
    assert!(!faults.domain_drain_timeout_is_forced(&altered));
    assert!(!faults.take_forced_domain_drain_timeout(&altered, Some(&commit), step));
}

#[test]
fn a_forced_drain_timeout_lets_the_refused_step_release_its_pause() {
    let faults = FaultInjection::default();
    let altered = domain("altered");
    let commit = transaction("commit");
    faults.force_next_domain_drain_timeout(altered.clone());
    let step = PausedDomainDrain::BeforeStep;
    assert!(faults.take_forced_domain_drain_timeout(&altered, Some(&commit), step));

    // The failed step drains its domain once more before it resumes it, however often it retries.
    let release = PausedDomainDrain::Other;
    assert!(!faults.take_forced_domain_drain_timeout(&altered, Some(&commit), release));
    assert!(!faults.take_forced_domain_drain_timeout(&altered, Some(&commit), release));
    assert!(faults.take_forced_domain_drain_timeout(&altered, Some(&commit), step));
}

#[test]
fn a_forced_drain_timeout_ends_once_no_execution_owns_its_domain() {
    let faults = FaultInjection::default();
    let altered = domain("altered");
    let commit = transaction("commit");
    let step = PausedDomainDrain::BeforeStep;
    faults.force_next_domain_drain_timeout(altered.clone());
    assert!(faults.take_forced_domain_drain_timeout(&altered, Some(&commit), step));

    assert!(!faults.take_forced_domain_drain_timeout(&altered, None, step));
    assert!(!faults.domain_drain_timeout_is_forced(&altered));
    assert!(!faults.take_forced_domain_drain_timeout(&altered, Some(&commit), step));
}

#[test]
fn a_forced_drain_timeout_refuses_a_drain_outside_an_executions_step_once() {
    let commit = transaction("commit");
    let outside_a_step = [
        (None, PausedDomainDrain::BeforeStep),
        (None, PausedDomainDrain::Other),
        (Some(&commit), PausedDomainDrain::Other),
    ];
    for (owner, drain) in outside_a_step {
        let faults = FaultInjection::default();
        let drained = domain("drained");
        faults.force_next_domain_drain_timeout(drained.clone());

        assert!(faults.take_forced_domain_drain_timeout(&drained, owner, drain));
        assert!(!faults.domain_drain_timeout_is_forced(&drained));
        assert!(!faults.take_forced_domain_drain_timeout(&drained, owner, drain));
        let step = PausedDomainDrain::BeforeStep;
        assert!(!faults.take_forced_domain_drain_timeout(&drained, Some(&commit), step));
    }
}

#[test]
fn a_forced_drain_timeout_refuses_only_its_own_domain() {
    let faults = FaultInjection::default();
    let altered = domain("altered");
    let unrelated = domain("unrelated");
    let commit = transaction("commit");
    let step = PausedDomainDrain::BeforeStep;
    faults.force_next_domain_drain_timeout(altered.clone());

    assert!(!faults.domain_drain_timeout_is_forced(&unrelated));
    assert!(!faults.take_forced_domain_drain_timeout(&unrelated, Some(&commit), step));
    assert!(faults.take_forced_domain_drain_timeout(&altered, Some(&commit), step));
}
