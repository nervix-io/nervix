//! What wakes a unit that visits every branch it holds.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of which decisions of a partition wake such a unit, and of how it meets
//!   the service that replaces the one it follows.
//! - **Depends on.** A partition service whose decisions the test makes.
//! - **Must not know.** What a unit keeps for its branches, or how an owner decides.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;

use super::*;
use crate::runtime::test_fixtures::{domain, named, string_branch_key};

/// How many keys the unit's partition admits while the unit looks at none of its branches.
const ADMITTED_KEYS: u64 = 1_000;

fn tenant(name: impl ToString) -> BranchKey {
    string_branch_key("tenant", &name.to_string()).expect("a test key has one field")
}

/// A unit that visits every branch it holds once its partition may have ended one, and the
/// partition it follows, whose table holds `acme` in its first lifetime.
struct VisitingUnit {
    runtime: Runtime,
    domain: DomainName,
    parametrizer: ParametrizerName,
    partition: TestBranchPartition,
    endings: FollowedEndings,
}

impl VisitingUnit {
    fn new() -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        let parametrizer = named::<ParametrizerName>("by_tenant");
        let partition = runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            Unit::SINGLE,
            named("node-1"),
            [(tenant("acme"), 1)],
        );
        let endings = FollowedEndings::new(&runtime, &domain, Some(&parametrizer), Unit::SINGLE);
        Self {
            runtime,
            domain,
            parametrizer,
            partition,
            endings,
        }
    }

    /// Whether the partition announced something the unit has to visit its branches for, since the
    /// unit was asked last.
    fn has_to_look(&mut self) -> bool {
        nervix_primitives::task::unconstrained(self.endings.changed())
            .now_or_never()
            .is_some()
    }
}

/// A unit that looked at all its branches for every key its partition admits would admit many keys
/// at a cost that grows with the square of their number.
#[test]
fn an_admitted_key_wakes_no_unit_that_visits_all_its_branches() {
    let mut unit = VisitingUnit::new();
    let mut version = 1;
    let mut decide = |partition: &TestBranchPartition, key: BranchKey, incarnation, kind| {
        version += 1;
        partition.publish(version, [(key, incarnation, kind)]);
    };

    for number in 0..ADMITTED_KEYS {
        decide(
            &unit.partition,
            tenant(number),
            number + 2,
            BranchDecisionKind::Create,
        );
    }
    assert!(!unit.has_to_look(), "a created branch ends no other one");

    decide(&unit.partition, tenant("acme"), 1, BranchDecisionKind::Keep);
    decide(
        &unit.partition,
        tenant("acme"),
        1,
        BranchDecisionKind::Record,
    );
    assert!(!unit.has_to_look(), "a kept lifetime goes on");
}

#[test]
fn whatever_can_end_a_branch_wakes_a_unit_that_visits_all_its_branches() {
    let mut unit = VisitingUnit::new();

    unit.partition
        .publish(2, [(tenant("acme"), 1, BranchDecisionKind::Drain)]);
    assert!(unit.has_to_look(), "a draining branch takes nothing more");
    assert!(!unit.has_to_look(), "one decision wakes the unit once");

    // A partition at its limit ends one branch in the decision that creates the next.
    unit.partition.publish(
        3,
        [
            (tenant("acme"), 1, BranchDecisionKind::Remove),
            (tenant("globex"), 2, BranchDecisionKind::Create),
        ],
    );
    assert!(unit.has_to_look(), "a removal beside a creation counts");

    // A node that missed decisions gets the owner's whole table, which can leave out any branch.
    unit.partition.replace(9, [(tenant("initech"), 7)]);
    assert!(
        unit.has_to_look(),
        "a whole table ends what it does not name"
    );
    assert!(!unit.has_to_look(), "one table wakes the unit once");
}

/// A schedule change can replace the partition's service while a unit that follows it goes on.
/// Others may hold the replaced service for longer, as a relay does until its next batch, so the
/// unit must not wait for the last of them to let it go.
#[test]
fn a_unit_moves_on_to_the_service_that_replaces_its_own_while_others_still_hold_that_one() {
    let mut unit = VisitingUnit::new();
    let replacement = unit.runtime.install_test_branch_partition(
        &unit.domain,
        &unit.parametrizer,
        Unit::SINGLE,
        named("node-2"),
        [(tenant("acme"), 1)],
    );
    assert!(
        !StdArc::ptr_eq(
            &unit.partition.service.view.load_full(),
            &replacement.service.view.load_full(),
        ),
        "the unit's first service is still held beside its replacement"
    );

    assert!(unit.has_to_look(), "another service can hold another table");
    assert!(!unit.has_to_look(), "one replacement wakes the unit once");
    replacement.publish(2, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
    assert!(unit.has_to_look(), "the unit follows the replacement");
}

#[test]
fn a_unit_without_a_parametrizer_waits_for_no_partition() {
    let mut unit = VisitingUnit::new();
    unit.endings = FollowedEndings::new(&unit.runtime, &unit.domain, None, Unit::SINGLE);
    unit.partition
        .publish(2, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
    assert!(!unit.has_to_look());
}
