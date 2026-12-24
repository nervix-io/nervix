//! Which writes a longer read of a domain finds, and which it does not.
//!
//! Layer: test harness.
//! - **Owns.** Owner checks of the records a longer read compares.
//! - **Depends on.** The state machine's apply and the fixtures of the domain change checks.
//! - **Must not know.** Who reads a domain for longer, or what such a read gathers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::domain_change::DomainRecords;

fn records(state: &StateMachineData) -> DomainRecords {
    state.domain_records(&tenant())
}

/// Moves the log to `index`, where the next write of a record then takes its place.
fn reach(state: &mut StateMachineData, index: u64) {
    use openraft::vote::RaftLeaderId as _;
    let leader = openraft::type_config::alias::CommittedLeaderIdOf::<crate::TypeConfig>::new(
        1,
        node("node-1"),
    );
    state.last_applied_log_id = Some(crate::LogIdOf::new(leader, index));
}

fn set_status(state: &mut StateMachineData, status: DomainStatus) {
    state
        .domains
        .get_mut(&tenant())
        .verified("the test domain exists")
        .status = status;
}

/// Records another ownership transition of the relay `raw` where it is, as a reset of a guest's
/// state writes its unit.
fn reset(state: &mut StateMachineData, raw: &str) {
    let captured = inputs(state);
    let mut after = captured
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    after
        .placement
        .unit_mut(&relay_unit(raw))
        .verified("the test domain schedules this relay")
        .ownership_transition = Some(recorded_transition());
    let change = captured.guest_state_change(&after);
    assert_eq!(commit(state, &change), ConsensusResponse::Applied);
}

fn unit_conflict(raw: &str) -> DomainReadConflict {
    DomainReadConflict::Unit {
        domain: tenant(),
        unit: relay_unit(raw),
    }
}

/// A write that a longer read of the domain finds, and the record it names for it.
struct Found {
    name: &'static str,
    write: fn(&mut StateMachineData),
    conflict: fn() -> DomainReadConflict,
}

const FOUND: [Found; 10] = [
    Found {
        name: "a guest's state was reset",
        write: |state| reset(state, "events"),
        conflict: || unit_conflict("events"),
    },
    Found {
        name: "a unit moved",
        write: |state| {
            let moved = relocation(state, "events", "node-2");
            assert_eq!(commit(state, &moved), ConsensusResponse::Applied);
        },
        conflict: || unit_conflict("events"),
    },
    Found {
        name: "a unit moved away and back",
        write: |state| {
            for owner in ["node-2", "node-1"] {
                let moved = relocation(state, "events", owner);
                assert_eq!(commit(state, &moved), ConsensusResponse::Applied);
            }
        },
        conflict: || unit_conflict("events"),
    },
    Found {
        name: "a unit took a replica where it is",
        write: |state| {
            let replicated = replicated_move(state, "events", "node-1", "node-2");
            assert_eq!(commit(state, &replicated), ConsensusResponse::Applied);
        },
        conflict: || unit_conflict("events"),
    },
    Found {
        name: "the Models changed",
        write: |state| {
            let changed = larger_buffer(state, "events");
            assert_eq!(commit(state, &changed), ConsensusResponse::Applied);
        },
        conflict: || DomainReadConflict::Schedule(tenant()),
    },
    Found {
        name: "the Models went and came back as they were",
        write: |state| {
            let before = state
                .schedule
                .scheduled(&tenant())
                .verified("the test domain is scheduled");
            reach(state, 40);
            state.schedule_domain(&tenant(), None);
            state.schedule_domain(&tenant(), Some(&before));
        },
        conflict: || DomainReadConflict::Schedule(tenant()),
    },
    Found {
        name: "the domain's stop ended",
        write: |state| set_status(state, DomainStatus::Stopped),
        conflict: || DomainReadConflict::Domain(tenant()),
    },
    Found {
        name: "the domain stopped and started",
        write: |state| {
            let domain = state
                .domains
                .get_mut(&tenant())
                .verified("the test domain exists");
            domain.start_version = domain
                .start_version
                .checked_add(1)
                .assured("a test starts its domain a few times");
        },
        conflict: || DomainReadConflict::Domain(tenant()),
    },
    Found {
        name: "the domain is paused",
        write: |state| set_status(state, DomainStatus::Paused),
        conflict: || DomainReadConflict::Domain(tenant()),
    },
    Found {
        name: "the domain went",
        write: |state| {
            state.schedule_domain(&tenant(), None);
            state.domains.remove(&tenant());
        },
        conflict: || DomainReadConflict::Domain(tenant()),
    },
];

#[test]
fn a_longer_read_names_the_first_record_a_write_left_meanwhile() {
    for found in FOUND {
        let mut state = cluster([
            relay("audit", "node-3", &[]),
            relay("events", "node-1", &[]),
        ]);
        let before = records(&state);

        (found.write)(&mut state);

        assert_eq!(
            records(&state).changed_since(&before),
            Some((found.conflict)()),
            "{}",
            found.name
        );
    }
}

/// A unit removed and created again counts its writes from the first one again, so its record has
/// the generation it had before.
#[test]
fn a_unit_that_went_and_came_back_is_found() {
    let mut state = cluster([
        relay("audit", "node-3", &[]),
        relay("events", "node-1", &[]),
    ]);
    let before = records(&state);
    let placed = state
        .schedule
        .scheduled(&tenant())
        .verified("the test domain is scheduled");
    let mut removed = placed.clone();
    removed.placement.remove_unit(&relay_unit("events"));

    reach(&mut state, 40);
    let removal = inputs(&state).placement_change(Some(&removed));
    assert_eq!(commit(&mut state, &removal), ConsensusResponse::Applied);
    let without = records(&state);
    reach(&mut state, 41);
    let creation = inputs(&state).placement_change(Some(&placed));
    assert_eq!(commit(&mut state, &creation), ConsensusResponse::Applied);

    assert_eq!(
        without.changed_since(&before),
        Some(unit_conflict("events"))
    );
    assert_eq!(
        records(&state).changed_since(&without),
        Some(unit_conflict("events"))
    );
    assert_eq!(
        generation(&state, &relay_unit("events")),
        RecordGeneration::FIRST,
        "the unit created again is a new record"
    );
    assert_eq!(
        records(&state).changed_since(&before),
        Some(unit_conflict("events"))
    );
}

#[test]
fn a_longer_read_finds_a_domain_as_it_was_whatever_happens_beside_its_records() {
    let mut state = cluster([
        relay("audit", "node-3", &[]),
        relay("events", "node-1", &[]),
    ]);
    let before = records(&state);
    let beside = [
        Event {
            name: "nothing was written",
            happen: |_| {},
        },
        Event {
            name: "a node was cordoned",
            happen: |state| cordon(state, "node-1"),
        },
        Event {
            name: "a node restarted",
            happen: |state| announce(state, "node-1", 2),
        },
        Event {
            name: "a node's run was lost",
            happen: |state| lose(state, "node-3"),
        },
        Event {
            name: "a node left",
            happen: |state| {
                let left = ["node-1", "node-2", "node-3"];
                set_membership(state, &left, &left);
            },
        },
        Event {
            name: "the cluster parameters changed",
            happen: change_parameters,
        },
        Event {
            name: "the domain declared a resource",
            happen: |state| {
                let table = ResourceName::parse("table").assured("the resource is a valid literal");
                state
                    .resources
                    .ensure_catalog(&tenant(), &table, &EntityLabels::default());
            },
        },
        Event {
            name: "the domain's labels were edited",
            happen: |state| {
                state
                    .domains
                    .get_mut(&tenant())
                    .verified("the test domain exists")
                    .labels = serde_json::from_value(serde_json::json!({ "owner": "platform" }))
                    .assured("the label is one valid key");
            },
        },
        Event {
            name: "the domain was paused and resumed",
            happen: |state| {
                set_status(state, DomainStatus::Paused);
                set_status(state, DomainStatus::Running);
            },
        },
        Event {
            name: "another domain was created",
            happen: |state| {
                let other = DomainName::parse("other").assured("the domain is a valid literal");
                let mut created = state
                    .domains
                    .get(&tenant())
                    .verified("the test domain exists")
                    .clone();
                created.id = other.clone();
                state.domains.insert(other, created);
            },
        },
    ];
    for event in beside {
        (event.happen)(&mut state);
        assert_eq!(
            records(&state).changed_since(&before),
            None,
            "{}",
            event.name
        );
    }
}
