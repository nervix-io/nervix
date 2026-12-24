//! Layer: test harness.
//!
//! - **Owns.** Which takeovers of a unit carry its state along and which leave it behind.
//! - **Depends on.** Placements of one unit, written out by hand.
//! - **Must not know.** How a schedule is planned or committed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_models::{ScheduledUnit, WasmStateGenerations};

use super::*;

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test names a valid node")
}

/// The takeover `id` of a unit that `source` ran and `destination` runs from then on.
fn takeover(
    id: &str,
    source: &str,
    destination: &str,
    state_recovery: OwnershipStateRecoveryOutcome,
) -> OwnershipTransition {
    OwnershipTransition {
        id: id.to_owned(),
        source: node(source),
        destination: node(destination),
        state_recovery,
        resets: Vec::new(),
    }
}

fn planned(id: &str, source: &str, destination: &str) -> OwnershipTransition {
    takeover(
        id,
        source,
        destination,
        OwnershipStateRecoveryOutcome::Complete,
    )
}

/// The schedules a statement sees of a node with one unit, each under the next revision.
struct Seen {
    owners: UnitOwners,
    revision: u64,
}

impl Seen {
    fn on(owner: &str) -> Self {
        let mut seen = Self {
            owners: UnitOwners::default(),
            revision: 0,
        };
        seen.next(Some(owner), None);
        seen
    }

    /// Follows the unit to `owner`, with `recorded` as the last takeover the schedule records.
    /// Returns the revision of that schedule.
    fn next(&mut self, owner: Option<&str>, recorded: Option<&OwnershipTransition>) -> u64 {
        self.revision += 1;
        let owner = owner.map(node);
        let unit = ScheduledUnit {
            assigned_nodes: owner.iter().cloned().collect(),
            primary_node: owner,
            ownership_transition: recorded.cloned(),
            wasm_state_generations: None::<WasmStateGenerations>,
            wasm_state_reset: None,
            wasm_state_recoveries: None,
        };
        let placement = NodePlacement {
            units: BTreeMap::from([(Unit::SINGLE, unit)]),
        };
        self.owners.follow(self.revision, &placement);
        self.revision
    }

    fn lost_since(&self, revision: u64) -> bool {
        self.owners.lost_state_since(Unit::SINGLE, revision)
    }
}

#[test]
fn a_unit_keeps_its_state_where_it_runs_and_through_every_planned_move() {
    let mut seen = Seen::on("node-1");
    seen.next(Some("node-1"), None);
    assert!(!seen.lost_since(1), "a commit that leaves the unit alone");

    let first = planned("first", "node-1", "node-2");
    seen.next(Some("node-2"), Some(&first));
    seen.next(Some("node-2"), Some(&first));
    let second = planned("second", "node-2", "node-1");
    seen.next(Some("node-1"), Some(&second));

    assert!(
        !seen.lost_since(1),
        "two planned moves in a row bring the state back to where it was"
    );
}

#[test]
fn a_takeover_after_a_failure_leaves_the_state_behind_until_the_statement_begins_again() {
    for recovery in [
        OwnershipStateRecoveryOutcome::Unverified,
        OwnershipStateRecoveryOutcome::Reset,
    ] {
        let mut seen = Seen::on("node-1");
        let forced = takeover("forced", "node-1", "node-2", recovery);
        let taken_over = seen.next(Some("node-2"), Some(&forced));

        assert!(seen.lost_since(1), "{recovery:?}: node-2 has an older copy");
        assert!(
            !seen.lost_since(taken_over),
            "{recovery:?}: what a run changes on node-2 from then on stays"
        );

        let back = planned("back", "node-2", "node-1");
        seen.next(Some("node-1"), Some(&back));
        assert!(
            seen.lost_since(1),
            "{recovery:?}: the planned move back carries the older copy"
        );
        assert!(!seen.lost_since(taken_over));
    }
}

#[test]
fn a_unit_nobody_runs_keeps_its_state_only_with_the_node_that_ran_it_last() {
    let mut returned = Seen::on("node-1");
    returned.next(None, None);
    returned.next(Some("node-1"), None);
    assert!(
        !returned.lost_since(1),
        "node-1 comes back to the state it saved"
    );

    let mut replaced = Seen::on("node-1");
    replaced.next(None, None);
    replaced.next(Some("node-2"), None);
    assert!(
        replaced.lost_since(1),
        "node-2 never had the state, and no takeover says so"
    );
}

#[test]
fn a_planned_move_that_names_another_former_owner_hides_a_takeover_in_between() {
    let mut seen = Seen::on("node-1");
    let later = planned("later", "node-2", "node-3");

    seen.next(Some("node-3"), Some(&later));

    assert!(
        seen.lost_since(1),
        "how node-2 got the unit from node-1 was never seen"
    );
}
