//! Layer: test harness.
//! Owns: what a replica task plans from the owner's catalog and announcements, and the property
//! that a replica catches every branch up with its owner however catalog reads, fetches and
//! announcements are lost, repeated or reordered, however often a branch's state is replaced by
//! one whose revisions start over, in whichever order the two nodes install the schedules that name
//! the new states, and when an installation on the replica's node fails first, and tells the owner
//! of every copy the owner waits for.
//! May depend on: the replica's branch checkpoints, the owner's catalog, typed branch keys and the
//! branches a lifecycle names.
//! Must not know: the interconnect, storage, or how a checkpoint is installed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
};

use nervix_models::{SchemaFingerprint, WasmStateGeneration};

use super::*;
use crate::runtime::{
    branch_checkpoint_catalog::{BranchCheckpointCatalog, CatalogRegistration},
    state_replication::checkpoint_listing::OwnerCheckpointListing,
    test_fixtures::string_branch_key,
};

const PAGE: NonZeroUsize = nonzero_ext::nonzero!(2_usize);

fn state() -> RuntimeState {
    RuntimeState::Deduplicator {
        schema: SchemaFingerprint::from_digest([7; 32]),
    }
}

/// The guest state of a branch in `generation`, the lifetime a reset replaces by the next one.
fn guest_state(generation: WasmStateGeneration) -> RuntimeState {
    RuntimeState::WasmProcessor {
        schema: SchemaFingerprint::from_digest([7; 32]),
        generation,
    }
}

fn generation(number: u64) -> WasmStateGeneration {
    WasmStateGeneration::try_from(number).expect("a test counts its generations from 1")
}

fn tenant(name: &str) -> Option<BranchKey> {
    string_branch_key("tenant", name)
}

fn named(branches: &[Option<BranchKey>]) -> NamedBranches {
    NamedBranches::from_keys(branches.iter().cloned())
}

fn rev(lsm: u64) -> CheckpointRevision {
    CheckpointRevision::new(nervix_models::CheckpointLineage::new(0), lsm)
}

/// `listing` as a replica receives it: converted to the interconnect envelope, encoded, decoded and
/// converted back, which leaves every page, branch, state and revision of it as the owner listed it.
fn through_the_wire(listing: CheckpointListing) -> CheckpointListing {
    let owner = OwnerCheckpointListing::Listed(listing);
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&owner.to_remote())
        .expect("a branch checkpoint listing encodes");
    let wire =
        rkyv::from_bytes::<nervix_interconnect::BranchCheckpointListing, rkyv::rancor::Error>(
            &bytes,
        )
        .expect("an encoded branch checkpoint listing decodes");
    let received = OwnerCheckpointListing::from_remote(wire).expect("a listed branch key decodes");
    assert_eq!(
        received, owner,
        "a listing reaches the replica exactly as its owner listed it"
    );
    let OwnerCheckpointListing::Listed(listing) = received else {
        panic!("a listed catalog reaches the replica listed");
    };
    listing
}

/// Read every page of `catalog` after the replica's cursor into `replica`.
fn read_catalog(replica: &mut ReplicaBranchCheckpoints, catalog: &BranchCheckpointCatalog) {
    loop {
        let listing = catalog.changes_after(replica.cursor(), PAGE);
        if !replica.apply(listing) {
            return;
        }
    }
}

fn step(branch: &Option<BranchKey>, held: Option<Held>, target: u64) -> BranchStep {
    BranchStep {
        branch: branch.clone(),
        state: state(),
        held,
        target: rev(target),
        acknowledge: false,
    }
}

#[test]
fn a_round_plans_a_step_only_for_branches_that_changed() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let beta = tenant("beta");
    let acme_entry = catalog.register(acme.clone(), state(), 1);
    let _beta_entry = catalog.register(beta.clone(), state(), 1);
    let lifecycle = named(&[acme.clone(), beta.clone()]);
    let mut replica = ReplicaBranchCheckpoints::default();
    read_catalog(&mut replica, &catalog);
    replica.follow_lifecycle(None, &lifecycle);

    let first = replica.plan(&lifecycle);
    assert_eq!(first.len(), 2);
    for planned in first {
        replica.settle(planned, StepOutcome::Settled(Held::Revision(rev(1))));
    }

    read_catalog(&mut replica, &catalog);
    assert_eq!(replica.plan(&lifecycle), Vec::new());

    acme_entry.record(2);
    read_catalog(&mut replica, &catalog);
    assert_eq!(
        replica.plan(&lifecycle),
        vec![step(&acme, Some(Held::Revision(rev(1))), 2)]
    );
}

/// Eight tenants: their hash order matches the order of their keys only by a one-in-40,320
/// accident, so steps in hash order fail the test in practice whatever the process's hash seed
/// is.
const TENANTS: [&str; 8] = [
    "acme", "beta", "coral", "delta", "ember", "fjord", "grove", "harbor",
];

#[test]
fn a_round_takes_its_branches_in_the_order_of_their_keys() {
    let mut in_key_order = vec![None];
    for name in TENANTS {
        in_key_order.push(tenant(name));
    }
    let lifecycle = named(&in_key_order);
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    // The owner's catalog lists the branches in the order they started, the reverse of their
    // keys' order.
    let mut entries = Vec::new();
    for branch in in_key_order.iter().rev() {
        entries.push(catalog.register(branch.clone(), state(), 1));
    }
    let mut replica = ReplicaBranchCheckpoints::default();
    read_catalog(&mut replica, &catalog);

    // The first round learns the branches from the catalog, and the second looks again at every
    // branch whose step failed.
    for _ in 0..2 {
        let mut planned = Vec::new();
        for step in replica.plan(&lifecycle) {
            planned.push(step.branch.clone());
            replica.settle(step, StepOutcome::Failed(None));
        }
        assert_eq!(planned, in_key_order);
    }
}

#[test]
fn a_branch_the_lifecycle_does_not_name_waits_for_the_lifecycle_that_names_it() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let _entry = catalog.register(acme.clone(), state(), 3);
    let without_acme = named(&[]);
    let with_acme = named(std::slice::from_ref(&acme));
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.follow_lifecycle(None, &without_acme);
    read_catalog(&mut replica, &catalog);

    assert_eq!(replica.plan(&without_acme), Vec::new());

    replica.follow_lifecycle(Some(&without_acme), &with_acme);
    assert_eq!(replica.plan(&with_acme), vec![step(&acme, None, 3)]);
}

#[test]
fn unparametrized_work_is_caught_up_whatever_the_lifecycle_names() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let _entry = catalog.register(None, state(), 3);
    let lifecycle = named(&[]);
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.follow_lifecycle(None, &lifecycle);
    read_catalog(&mut replica, &catalog);

    let planned = replica.plan(&lifecycle);
    assert_eq!(planned, vec![step(&None, None, 3)]);
    for held in planned {
        replica.settle(held, StepOutcome::Settled(Held::Revision(rev(3))));
    }
    replica.follow_lifecycle(Some(&lifecycle), &lifecycle);
    assert_eq!(
        replica.held.get(&None),
        Some(&HeldCheckpoint {
            state: state(),
            held: Held::Revision(rev(3)),
        }),
        "a lifecycle that does not name unparametrized work never drops what this node holds of it"
    );
}

/// A step can fail on the way, or its copy cannot be kept. The branch is looked at again either way.
#[test]
fn a_failed_step_is_planned_again_with_what_was_learned() {
    let held = Held::Revision(rev(2));
    for outcome in [StepOutcome::Failed(Some(held)), StepOutcome::NotKept(held)] {
        let catalog = BranchCheckpointCatalog::with_epoch(1);
        let acme = tenant("acme");
        let _entry = catalog.register(acme.clone(), state(), 4);
        let lifecycle = named(std::slice::from_ref(&acme));
        let mut replica = ReplicaBranchCheckpoints::default();
        read_catalog(&mut replica, &catalog);
        replica.follow_lifecycle(None, &lifecycle);

        let planned = replica.plan(&lifecycle);
        assert_eq!(planned, vec![step(&acme, None, 4)]);
        for failed in planned {
            replica.settle(failed, outcome);
        }

        assert_eq!(
            replica.plan(&lifecycle),
            vec![step(&acme, Some(held), 4)],
            "{outcome:?}"
        );
    }
}

/// What told the owner of a replica's copy can be lost with the replica task that was to repeat it.
/// An owner that waits for the copy lists it as one it waits for, and the replica tells it once
/// more, once.
#[test]
fn a_checkpoint_the_owner_waits_for_is_acknowledged_although_it_is_held_already() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let beta = tenant("beta");
    let _acme_entry = catalog.register(acme.clone(), state(), 3);
    let _beta_entry = catalog.register(beta.clone(), state(), 3);
    let lifecycle = named(&[acme.clone(), beta]);
    let mut replica = ReplicaBranchCheckpoints::default();
    read_catalog(&mut replica, &catalog);
    replica.follow_lifecycle(None, &lifecycle);
    for planned in replica.plan(&lifecycle) {
        replica.settle(planned, StepOutcome::Settled(Held::Revision(rev(3))));
    }

    catalog.begin_wait(&acme);
    read_catalog(&mut replica, &catalog);
    let acknowledged = BranchStep {
        acknowledge: true,
        ..step(&acme, Some(Held::Revision(rev(3))), 3)
    };
    let planned = replica.plan(&lifecycle);
    assert_eq!(planned, vec![acknowledged.clone()]);
    for failed in planned {
        replica.settle(failed, StepOutcome::Failed(Some(Held::Revision(rev(3)))));
    }

    let planned = replica.plan(&lifecycle);
    assert_eq!(
        planned,
        vec![acknowledged],
        "an acknowledgement that failed is still owed"
    );
    for told in planned {
        replica.settle(told, StepOutcome::Settled(Held::Revision(rev(3))));
    }
    read_catalog(&mut replica, &catalog);
    assert_eq!(replica.plan(&lifecycle), Vec::new());
}

/// The list that names a branch and the catalog that lists its checkpoint reach a replica on their
/// own, so it can read that the owner waits for a branch it does not know yet.
#[test]
fn a_branch_the_owner_waits_for_is_acknowledged_once_the_lifecycle_names_it() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let _entry = catalog.register(acme.clone(), state(), 3);
    catalog.begin_wait(&acme);
    let without_acme = named(&[]);
    let with_acme = named(std::slice::from_ref(&acme));
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.follow_lifecycle(None, &without_acme);
    read_catalog(&mut replica, &catalog);
    assert_eq!(replica.plan(&without_acme), Vec::new());

    replica.follow_lifecycle(Some(&without_acme), &with_acme);
    assert_eq!(
        replica.plan(&with_acme),
        vec![BranchStep {
            acknowledge: true,
            ..step(&acme, None, 3)
        }]
    );
}

/// Each node installs a schedule on its own, so a replica can read of the state of a reset before
/// its own node installs the schedule that names it. The owner lists the checkpoint once, and nothing
/// more happens to a branch without input.
#[test]
fn a_state_the_schedule_does_not_name_yet_waits_for_the_next_schedule() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let _fresh = catalog.register(acme.clone(), guest_state(generation(2)), 1);
    let lifecycle = named(std::slice::from_ref(&acme));
    let mut replica = ReplicaBranchCheckpoints::default();
    read_catalog(&mut replica, &catalog);
    replica.follow_lifecycle(None, &lifecycle);
    assert!(
        !replica.awaits_schedule(),
        "no step has found a state the schedule does not name yet"
    );
    let fetch = BranchStep {
        state: guest_state(generation(2)),
        ..step(&acme, None, 1)
    };
    for _ in 0..2 {
        let planned = replica.plan(&lifecycle);
        assert_eq!(planned, vec![fetch.clone()]);
        for unscheduled in planned {
            replica.settle(unscheduled, StepOutcome::Unscheduled);
        }
        assert!(replica.awaits_schedule());
        read_catalog(&mut replica, &catalog);
    }

    let planned = replica.plan(&lifecycle);
    assert_eq!(planned, vec![fetch]);
    for fetched in planned {
        replica.settle(fetched, StepOutcome::Settled(Held::Revision(rev(1))));
    }
    assert!(!replica.awaits_schedule());
    assert_eq!(replica.plan(&lifecycle), Vec::new());
}

/// An entity swap that fails puts the preceding schedule back while the replica's round fetches.
/// The node installs the swap's schedule again later, when the owner has long listed the checkpoint.
#[test]
fn a_fetch_another_schedule_overtook_waits_for_the_schedule_that_names_its_state_again() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let _fresh = catalog.register(acme.clone(), guest_state(generation(2)), 1);
    let lifecycle = named(std::slice::from_ref(&acme));
    let mut replica = ReplicaBranchCheckpoints::default();
    read_catalog(&mut replica, &catalog);
    replica.follow_lifecycle(None, &lifecycle);
    let fetch = BranchStep {
        state: guest_state(generation(2)),
        ..step(&acme, Some(Held::Nothing), 1)
    };

    for overtaken in replica.plan(&lifecycle) {
        replica.settle(overtaken, StepOutcome::Overtaken(Held::Nothing));
    }
    assert!(replica.awaits_schedule());

    let under_the_preceding_schedule = replica.plan(&lifecycle);
    assert_eq!(under_the_preceding_schedule, vec![fetch.clone()]);
    for unscheduled in under_the_preceding_schedule {
        replica.settle(unscheduled, StepOutcome::Unscheduled);
    }
    assert!(replica.awaits_schedule());

    let under_the_repeated_schedule = replica.plan(&lifecycle);
    assert_eq!(under_the_repeated_schedule, vec![fetch]);
    for fetched in under_the_repeated_schedule {
        replica.settle(fetched, StepOutcome::Settled(Held::Revision(rev(1))));
    }
    assert!(!replica.awaits_schedule());
    assert_eq!(replica.plan(&lifecycle), Vec::new());
}

/// A replica that installs the schedule of a reset before its owner does still reads of the ended
/// state.
#[test]
fn an_ended_state_the_owner_still_lists_gives_way_to_the_new_one() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let ended = catalog.register(acme.clone(), guest_state(generation(1)), 8);
    let lifecycle = named(std::slice::from_ref(&acme));
    let mut replica = ReplicaBranchCheckpoints::default();
    read_catalog(&mut replica, &catalog);
    replica.follow_lifecycle(None, &lifecycle);
    for unscheduled in replica.plan(&lifecycle) {
        replica.settle(unscheduled, StepOutcome::Unscheduled);
    }

    let _fresh = catalog.register(acme.clone(), guest_state(generation(2)), 1);
    drop(ended);
    read_catalog(&mut replica, &catalog);

    assert_eq!(
        replica.plan(&lifecycle),
        vec![BranchStep {
            state: guest_state(generation(2)),
            ..step(&acme, None, 1)
        }]
    );
}

/// An owner lists a branch with its state for as long as it has that state, so a state that only an
/// announcement names has ended.
#[test]
fn a_state_only_an_announcement_names_has_ended() {
    let acme = tenant("acme");
    let lifecycle = named(std::slice::from_ref(&acme));
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.take_announced(HashMap::from_iter([(
        acme.clone(),
        AnnouncedCheckpoint {
            state: guest_state(generation(1)),
            revision: rev(5),
        },
    )]));
    let planned = replica.plan(&lifecycle);
    assert_eq!(planned.len(), 1);
    for unscheduled in planned {
        replica.settle(unscheduled, StepOutcome::Unscheduled);
    }

    assert_eq!(replica.plan(&lifecycle), Vec::new());
    assert!(!replica.awaits_schedule());
}

/// The owner of a processor installs the schedule of a reset before its replica does, and announces
/// a copy of the new state. The announcement overtakes the word of what changed among the branches.
/// The replica lets it go, and waits for its schedule by the entry it reads after that.
#[test]
fn an_announced_state_the_schedule_does_not_name_yet_waits_by_its_entry() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let lifecycle = named(std::slice::from_ref(&acme));
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.take_announced(HashMap::from_iter([(
        acme.clone(),
        AnnouncedCheckpoint {
            state: guest_state(generation(2)),
            revision: rev(1),
        },
    )]));
    for unscheduled in replica.plan(&lifecycle) {
        replica.settle(unscheduled, StepOutcome::Unscheduled);
    }
    assert!(!replica.awaits_schedule());

    let _fresh = catalog.register(acme.clone(), guest_state(generation(2)), 1);
    read_catalog(&mut replica, &catalog);
    let fetch = BranchStep {
        state: guest_state(generation(2)),
        ..step(&acme, None, 1)
    };
    let planned = replica.plan(&lifecycle);
    assert_eq!(planned, vec![fetch.clone()]);
    for unscheduled in planned {
        replica.settle(unscheduled, StepOutcome::Unscheduled);
    }
    assert!(replica.awaits_schedule());
    assert_eq!(replica.plan(&lifecycle), vec![fetch]);
}

#[test]
fn an_announcement_of_another_state_never_hides_the_catalogued_checkpoint() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let _entry = catalog.register(acme.clone(), state(), 2);
    let lifecycle = named(std::slice::from_ref(&acme));
    let replaced = RuntimeState::WindowProcessor {
        schema: SchemaFingerprint::from_digest([9; 32]),
    };
    let mut replica = ReplicaBranchCheckpoints::default();
    read_catalog(&mut replica, &catalog);
    replica.follow_lifecycle(None, &lifecycle);

    replica.take_announced(HashMap::from_iter([(
        acme.clone(),
        AnnouncedCheckpoint {
            state: replaced,
            revision: rev(40),
        },
    )]));

    assert_eq!(
        replica.plan(&lifecycle),
        vec![BranchStep {
            acknowledge: true,
            ..step(&acme, None, 2)
        }]
    );
}

#[test]
fn a_new_state_is_fetched_although_its_revisions_start_over() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let lifecycle = named(std::slice::from_ref(&acme));
    let ended = catalog.register(acme.clone(), guest_state(generation(1)), 8);
    let mut replica = ReplicaBranchCheckpoints::default();
    read_catalog(&mut replica, &catalog);
    replica.follow_lifecycle(None, &lifecycle);
    for planned in replica.plan(&lifecycle) {
        replica.settle(planned, StepOutcome::Settled(Held::Revision(rev(8))));
    }

    let fresh = catalog.register(acme.clone(), guest_state(generation(2)), 2);
    drop(ended);
    read_catalog(&mut replica, &catalog);
    let planned = replica.plan(&lifecycle);
    assert_eq!(
        planned,
        vec![BranchStep {
            state: guest_state(generation(2)),
            ..step(&acme, None, 2)
        }],
        "revision 8 of the state a reset ended says nothing about revision 2 of the new one"
    );
    for fetched in planned {
        replica.settle(fetched, StepOutcome::Settled(Held::Revision(rev(2))));
    }

    fresh.record(3);
    read_catalog(&mut replica, &catalog);
    assert_eq!(
        replica.plan(&lifecycle),
        vec![BranchStep {
            state: guest_state(generation(2)),
            ..step(&acme, Some(Held::Revision(rev(2))), 3)
        }]
    );
}

#[test]
fn an_announced_new_state_is_never_acknowledged_with_what_is_held_of_the_ended_one() {
    let acme = tenant("acme");
    let lifecycle = named(std::slice::from_ref(&acme));
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.settle(
        BranchStep {
            state: guest_state(generation(1)),
            ..step(&acme, None, 8)
        },
        StepOutcome::Settled(Held::Revision(rev(8))),
    );

    replica.take_announced(HashMap::from_iter([(
        acme.clone(),
        AnnouncedCheckpoint {
            state: guest_state(generation(2)),
            revision: rev(2),
        },
    )]));

    assert_eq!(
        replica.plan(&lifecycle),
        vec![BranchStep {
            state: guest_state(generation(2)),
            acknowledge: true,
            ..step(&acme, None, 2)
        }]
    );
}

#[test]
fn an_announced_revision_is_acknowledged_even_when_already_held() {
    let acme = tenant("acme");
    let lifecycle = named(std::slice::from_ref(&acme));
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.settle(
        step(&acme, None, 5),
        StepOutcome::Settled(Held::Revision(rev(5))),
    );

    replica.take_announced(HashMap::from_iter([(
        acme.clone(),
        AnnouncedCheckpoint {
            state: state(),
            revision: rev(5),
        },
    )]));

    assert_eq!(
        replica.plan(&lifecycle),
        vec![BranchStep {
            acknowledge: true,
            ..step(&acme, Some(Held::Revision(rev(5))), 5)
        }]
    );
}

#[test]
fn a_restarted_listing_replaces_what_the_replica_knew_of_the_owner() {
    let acme = tenant("acme");
    let beta = tenant("beta");
    let lifecycle = named(&[acme.clone(), beta.clone()]);
    let first_owner = BranchCheckpointCatalog::with_epoch(1);
    let _acme_entry = first_owner.register(acme.clone(), state(), 2);
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.follow_lifecycle(None, &lifecycle);
    read_catalog(&mut replica, &first_owner);
    for planned in replica.plan(&lifecycle) {
        replica.settle(planned, StepOutcome::Settled(Held::Revision(rev(2))));
    }

    let second_owner = BranchCheckpointCatalog::with_epoch(2);
    let _beta_entry = second_owner.register(beta.clone(), state(), 1);
    read_catalog(&mut replica, &second_owner);

    assert_eq!(replica.plan(&lifecycle), vec![step(&beta, None, 1)]);
}

#[test]
fn a_returning_owner_with_a_lower_number_replaces_a_copy_from_the_previous_run() {
    let acme = tenant("acme");
    let lifecycle = named(std::slice::from_ref(&acme));
    let first_run = BranchCheckpointCatalog::with_epoch(1);
    let _old = first_run.register_in_line(
        acme.clone(),
        state(),
        nervix_models::CheckpointLineage::new(10),
        5,
    );
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.follow_lifecycle(None, &lifecycle);
    read_catalog(&mut replica, &first_run);
    for planned in replica.plan(&lifecycle) {
        replica.settle(
            planned,
            StepOutcome::Settled(Held::Revision(CheckpointRevision::new(
                nervix_models::CheckpointLineage::new(10),
                5,
            ))),
        );
    }

    let second_run = BranchCheckpointCatalog::with_epoch(2);
    let _current = second_run.register_in_line(
        acme.clone(),
        state(),
        nervix_models::CheckpointLineage::new(11),
        3,
    );
    read_catalog(&mut replica, &second_run);

    assert_eq!(
        replica.plan(&lifecycle),
        vec![BranchStep {
            target: CheckpointRevision::new(nervix_models::CheckpointLineage::new(11), 3),
            ..step(
                &acme,
                Some(Held::Revision(CheckpointRevision::new(
                    nervix_models::CheckpointLineage::new(10),
                    5
                ))),
                3
            )
        }],
        "a checkpoint from another owner run is not current because its local number is higher"
    );
}

#[test]
fn a_dropped_branch_is_read_again_from_this_nodes_copy_once_named_again() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let _entry = catalog.register(acme.clone(), state(), 2);
    let with_acme = named(std::slice::from_ref(&acme));
    let without_acme = named(&[]);
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.follow_lifecycle(None, &with_acme);
    read_catalog(&mut replica, &catalog);
    for planned in replica.plan(&with_acme) {
        replica.settle(planned, StepOutcome::Settled(Held::Revision(rev(2))));
    }

    replica.follow_lifecycle(Some(&with_acme), &without_acme);
    replica.follow_lifecycle(Some(&without_acme), &with_acme);

    assert_eq!(replica.plan(&with_acme), vec![step(&acme, None, 2)]);
}

/// A sync counts a copy only for the state it belongs to.
#[nervix_primitives::test]
async fn a_new_state_this_node_holds_nothing_of_is_lacking() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let lifecycle = named(std::slice::from_ref(&acme));
    let ended = catalog.register(acme.clone(), guest_state(generation(1)), 30);
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.follow_lifecycle(None, &lifecycle);
    read_catalog(&mut replica, &catalog);
    for planned in replica.plan(&lifecycle) {
        replica.settle(planned, StepOutcome::Settled(Held::Revision(rev(30))));
    }
    assert_eq!(replica.look_again_at_lacking(&lifecycle).await, 0);

    let _fresh = catalog.register(acme.clone(), guest_state(generation(2)), 1);
    drop(ended);
    read_catalog(&mut replica, &catalog);
    assert_eq!(
        replica.look_again_at_lacking(&lifecycle).await,
        1,
        "a sync does not count a copy of the state the reset ended"
    );
    for planned in replica.plan(&lifecycle) {
        replica.settle(planned, StepOutcome::Settled(Held::Revision(rev(1))));
    }
    assert_eq!(replica.look_again_at_lacking(&lifecycle).await, 0);
}

/// An owner lists the state of a branch as the branch begins, at revision zero. A guest that has not
/// saved by then has no copy to give, so its replica is as complete as it can be, until the owner
/// lists the first save.
#[nervix_primitives::test]
async fn a_state_without_a_save_is_lacking_from_its_first_save_on() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let guest = guest_state(generation(1));
    let lifecycle = named(std::slice::from_ref(&acme));
    let entry = catalog.register(acme.clone(), guest, 0);
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.follow_lifecycle(None, &lifecycle);
    read_catalog(&mut replica, &catalog);
    assert_eq!(
        replica.look_again_at_lacking(&lifecycle).await,
        1,
        "this node has not asked for the state yet"
    );
    for planned in replica.plan(&lifecycle) {
        replica.settle(planned, StepOutcome::Settled(Held::NothingSaved(rev(0))));
    }
    assert_eq!(replica.look_again_at_lacking(&lifecycle).await, 0);
    assert_eq!(replica.plan(&lifecycle), Vec::new());

    entry.record(1);
    read_catalog(&mut replica, &catalog);
    assert_eq!(
        replica.look_again_at_lacking(&lifecycle).await,
        1,
        "the guest has saved something meanwhile"
    );
    let first_save = BranchStep {
        state: guest,
        ..step(&acme, Some(Held::NothingSaved(rev(0))), 1)
    };
    assert_eq!(replica.plan(&lifecycle), vec![first_save]);
    assert_eq!(
        Held::NothingSaved(rev(0)).after_revision(),
        None,
        "this node asks for the first save as one that holds nothing"
    );
}

/// A sync waits until no branch the owner listed is missing on the replica. A round can end with
/// one missing: its step failed, or the owner had nothing newer to give when it was asked.
#[nervix_primitives::test]
async fn a_round_counts_the_branches_it_left_behind_and_looks_at_them_again() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let beta = tenant("beta");
    let unnamed = tenant("unnamed");
    let _acme_entry = catalog.register(acme.clone(), state(), 3);
    let _beta_entry = catalog.register(beta.clone(), state(), 4);
    let _unnamed_entry = catalog.register(unnamed, state(), 5);
    let lifecycle = named(&[acme.clone(), beta.clone()]);
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.follow_lifecycle(None, &lifecycle);
    read_catalog(&mut replica, &catalog);
    assert_eq!(
        replica.look_again_at_lacking(&lifecycle).await,
        2,
        "this node looked at neither branch yet, and may not hold one the lifecycle does not name"
    );

    for planned in replica.plan(&lifecycle) {
        replica.settle(planned, StepOutcome::Settled(Held::Revision(rev(3))));
    }
    assert_eq!(
        replica.look_again_at_lacking(&lifecycle).await,
        1,
        "the owner gave an older checkpoint of one branch than it listed"
    );
    let again = step(&beta, Some(Held::Revision(rev(3))), 4);
    assert_eq!(replica.plan(&lifecycle), vec![again.clone()]);
    replica.settle(again, StepOutcome::Settled(Held::Revision(rev(4))));
    assert_eq!(replica.look_again_at_lacking(&lifecycle).await, 0);
    assert_eq!(replica.plan(&lifecycle), Vec::new());
}

/// The branches the property draws from, the absent key for unparametrized work among them.
const PROPERTY_BRANCHES: usize = 4;

/// One step of a catch-up sequence, decoded from fuzz input.
#[derive(Debug, Clone, Copy)]
enum Operation {
    /// The owner starts the state of a branch, or replaces it, at the newest revision it had.
    Start(usize),
    /// The committed schedule gives a branch a new state, whose revisions start over, as a reset
    /// does. Each node installs it on its own.
    Reset(usize),
    /// The owner's state of a branch publishes a new revision.
    Publish(usize),
    /// The owner's state of a branch goes away.
    Stop(usize),
    /// The owner's catalog is replaced, as a new owner or an owner restart replaces it.
    ReplaceCatalog,
    /// The owner's branch lifecycle starts or stops naming a branch.
    Name(usize),
    Evict(usize),
    /// The replica installs the owner's branch lifecycle.
    SyncLifecycle,
    /// The owner announces a branch's revision, or one it announced earlier, to the replica.
    Announce(usize),
    AnnounceStale(usize),
    /// The owner begins to wait until the replica tells it that it holds a branch's checkpoint, as
    /// if nothing the replica said so far had reached it.
    Await(usize),
    /// The replica runs a round: it reads the catalog unless the read is lost, takes the
    /// announcements, and each planned step fails when its bit in `failures` is set.
    Round {
        catalog_lost: bool,
        failures: u8,
    },
    /// The owner installs the committed schedule. A running branch goes on in its new state.
    OwnerInstalls,
    /// The replica installs the committed schedule, which starts a round when a branch waits for a
    /// schedule.
    ReplicaInstalls {
        catalog_lost: bool,
        failures: u8,
    },
    /// The replica installs the committed schedule with an entity swap that fails, so it puts the
    /// schedule it had back while the round that the installation started still fetches.
    ReplicaSwapFails,
}

impl Operation {
    /// The bit of a start's opcode that makes it a reset.
    const RESET: u8 = 0x40;
    /// The bit of a publication's opcode that has the owner wait for the branch instead.
    const AWAITS: u8 = 0x40;
    /// The bit of the opcode of the owner's installation that makes it the replica's failed swap.
    const SWAP_FAILS: u8 = 0x40;
    /// The bit of the opcode of a round, or of an installation, that loses the round's catalog
    /// read.
    const CATALOG_LOST: u8 = 0x80;

    fn decode(bytes: &[u8]) -> Vec<Self> {
        let mut operations = Vec::new();
        let mut bytes = bytes.iter().copied();
        while let Some(opcode) = bytes.next() {
            let branch = usize::from(opcode >> 4) % PROPERTY_BRANCHES;
            let operation = match opcode % 12 {
                0 if opcode & Self::RESET != 0 => Self::Reset(branch),
                0 => Self::Start(branch),
                1 if opcode & Self::AWAITS != 0 => Self::Await(branch),
                1 => Self::Publish(branch),
                2 => Self::Stop(branch),
                3 => Self::ReplaceCatalog,
                4 => Self::Name(branch),
                5 => Self::Evict(branch),
                6 => Self::SyncLifecycle,
                7 => Self::Announce(branch),
                8 => Self::AnnounceStale(branch),
                9 if opcode & Self::SWAP_FAILS != 0 => Self::ReplicaSwapFails,
                9 => Self::OwnerInstalls,
                round => {
                    let Some(failures) = bytes.next() else {
                        break;
                    };
                    let catalog_lost = opcode & Self::CATALOG_LOST != 0;
                    if round == 10 {
                        Self::ReplicaInstalls {
                            catalog_lost,
                            failures,
                        }
                    } else {
                        Self::Round {
                            catalog_lost,
                            failures,
                        }
                    }
                }
            };
            operations.push(operation);
        }
        operations
    }
}

/// The owner's live state of one branch.
struct OwnerBranch {
    lsm: u64,
    registration: CatalogRegistration,
}

/// One state of one branch, as a store names what it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct StateOfBranch {
    branch: usize,
    generation: WasmStateGeneration,
}

/// One revision of a branch's state that the owner told the replica of or waits for.
#[derive(Debug, Clone, Copy)]
struct Announcement {
    generation: WasmStateGeneration,
    lsm: u64,
}

/// The generation one schedule names for each branch: the first one until a reset replaced it.
#[derive(Debug, Clone, Default)]
struct Generations(BTreeMap<usize, WasmStateGeneration>);

impl Generations {
    fn of(&self, branch: usize) -> WasmStateGeneration {
        match self.0.get(&branch) {
            Some(generation) => *generation,
            None => WasmStateGeneration::FIRST,
        }
    }

    fn reset(&mut self, branch: usize) {
        let next = u64::from(self.of(branch))
            .checked_add(1)
            .expect("a property resets far fewer than 2^64 times");
        self.0.insert(branch, generation(next));
    }
}

/// How the replica's node comes to its newest schedule once the owner has stopped changing.
#[derive(Debug, Clone, Copy)]
enum LastInstallation {
    /// It installs the schedule once.
    Succeeds,
    /// The entity swap that installs the schedule fails once and is repeated.
    FailsFirst,
}

/// An owner and a replica of one entity, driven through a catch-up sequence.
struct CatchUpProperty {
    branches: Vec<Option<BranchKey>>,
    catalog: BranchCheckpointCatalog,
    next_epoch: u64,
    /// The newest schedule, which each node installs on its own, so either node can be ahead of the
    /// other.
    committed: Generations,
    owner_schedule: Generations,
    replica_schedule: Generations,
    /// The schedule the replica's node installs while the running round fetches, if any.
    installed_meanwhile: Option<Generations>,
    /// The newest revision each branch's state reached on the owner, which a restarted state
    /// resumes from, so the owner's revisions of one state never fall.
    newest: BTreeMap<usize, u64>,
    live: BTreeMap<usize, OwnerBranch>,
    owner_lifecycle: BTreeSet<usize>,
    replica_lifecycle: BTreeSet<usize>,
    /// What the replica's stable storage holds of each state.
    replica_store: BTreeMap<StateOfBranch, u64>,
    /// The announcements the replica received and has not taken yet.
    inbox: BTreeMap<usize, Announcement>,
    /// Every revision the owner announced for each branch, newest last.
    announced: BTreeMap<usize, Vec<Announcement>>,
    /// What the owner waits to hear that the replica holds. It hears only what the replica says
    /// after the wait began.
    awaited: BTreeMap<usize, Announcement>,
    replica: ReplicaBranchCheckpoints,
}

impl CatchUpProperty {
    fn new() -> Self {
        let mut branches = vec![None];
        for index in 1..PROPERTY_BRANCHES {
            branches.push(tenant(&format!("tenant-{index}")));
        }
        Self {
            branches,
            catalog: BranchCheckpointCatalog::with_epoch(0),
            next_epoch: 1,
            committed: Generations::default(),
            owner_schedule: Generations::default(),
            replica_schedule: Generations::default(),
            installed_meanwhile: None,
            newest: BTreeMap::new(),
            live: BTreeMap::new(),
            owner_lifecycle: BTreeSet::new(),
            replica_lifecycle: BTreeSet::new(),
            replica_store: BTreeMap::new(),
            inbox: BTreeMap::new(),
            announced: BTreeMap::new(),
            awaited: BTreeMap::new(),
            replica: ReplicaBranchCheckpoints::default(),
        }
    }

    fn run(&mut self, operations: Vec<Operation>, last_installation: LastInstallation) {
        for operation in operations {
            self.apply(operation);
            self.check_held();
        }
        self.converge(last_installation);
    }

    fn apply(&mut self, operation: Operation) {
        match operation {
            Operation::Start(branch) => self.start(branch),
            Operation::Reset(branch) => self.committed.reset(branch),
            Operation::Publish(branch) => self.publish(branch),
            Operation::Stop(branch) => {
                self.live.remove(&branch);
                self.awaited.remove(&branch);
            }
            Operation::ReplaceCatalog => self.replace_catalog(),
            Operation::Name(branch) => {
                self.owner_lifecycle.insert(branch);
            }
            Operation::Evict(branch) => {
                self.owner_lifecycle.remove(&branch);
            }
            Operation::SyncLifecycle => self.sync_lifecycle(),
            Operation::Announce(branch) => {
                if let Some(owned) = self.live.get(&branch) {
                    let announcement = Announcement {
                        generation: self.owner_schedule.of(branch),
                        lsm: owned.lsm,
                    };
                    self.receive_announcement(branch, announcement);
                    self.announced.entry(branch).or_default().push(announcement);
                }
            }
            Operation::AnnounceStale(branch) => {
                let stale = match self.announced.get(&branch) {
                    Some(revisions) => revisions.first().copied(),
                    None => None,
                };
                if let Some(stale) = stale {
                    self.receive_announcement(branch, stale);
                }
            }
            Operation::Await(branch) => self.await_replica(branch),
            Operation::Round {
                catalog_lost,
                failures,
            } => self.round(catalog_lost, failures),
            Operation::OwnerInstalls => self.owner_installs(),
            Operation::ReplicaInstalls {
                catalog_lost,
                failures,
            } => self.replica_installs(catalog_lost, failures),
            Operation::ReplicaSwapFails => self.replica_swap_fails(),
        }
    }

    fn start(&mut self, branch: usize) {
        let lsm = match self.newest.get(&branch) {
            Some(newest) => *newest,
            None => 0,
        };
        let registration = self.catalog.register(
            self.branches[branch].clone(),
            guest_state(self.owner_schedule.of(branch)),
            lsm,
        );
        self.live.insert(branch, OwnerBranch { lsm, registration });
        // The catalog forgets that anyone waited for the state before this one.
        self.awaited.remove(&branch);
    }

    /// The owner waits until the replica tells it that it holds the checkpoint the state of
    /// `branch` is at now. A wait that goes on already stays the one it was.
    fn await_replica(&mut self, branch: usize) {
        let Some(owned) = self.live.get(&branch) else {
            return;
        };
        self.catalog.begin_wait(&self.branches[branch]);
        self.awaited.entry(branch).or_insert(Announcement {
            generation: self.owner_schedule.of(branch),
            lsm: owned.lsm,
        });
    }

    /// The replica tells the owner that it holds revision `held` of the state `branch` has in
    /// `generation`, which ends a wait for that one or an earlier one.
    fn hear(&mut self, branch: usize, generation: WasmStateGeneration, held: Held) {
        let Some(awaited) = self.awaited.get(&branch) else {
            return;
        };
        if awaited.generation != generation || !held.covers(rev(awaited.lsm)) {
            return;
        }
        self.awaited.remove(&branch);
        self.catalog.end_wait(&self.branches[branch]);
    }

    fn owner_installs(&mut self) {
        let replaced = std::mem::replace(&mut self.owner_schedule, self.committed.clone());
        for branch in 0..PROPERTY_BRANCHES {
            if self.owner_schedule.of(branch) == replaced.of(branch) {
                continue;
            }
            self.newest.remove(&branch);
            if self.live.contains_key(&branch) {
                self.start(branch);
            }
        }
    }

    fn replica_installs(&mut self, catalog_lost: bool, failures: u8) {
        self.replica_schedule = self.committed.clone();
        if self.replica.awaits_schedule() {
            self.round(catalog_lost, failures);
        }
    }

    /// Each of the two installations starts a round when a branch waits for a schedule. The first
    /// round still fetches as the second installation puts the preceding schedule back.
    fn replica_swap_fails(&mut self) {
        let preceding = std::mem::replace(&mut self.replica_schedule, self.committed.clone());
        if self.replica.awaits_schedule() {
            self.installed_meanwhile = Some(preceding.clone());
            self.round(false, 0);
            self.installed_meanwhile = None;
        }
        self.replica_schedule = preceding;
        if self.replica.awaits_schedule() {
            self.round(false, 0);
        }
    }

    fn publish(&mut self, branch: usize) {
        let Some(owned) = self.live.get_mut(&branch) else {
            return;
        };
        owned.lsm = owned
            .lsm
            .checked_add(1)
            .expect("a property publishes far fewer than 2^64 revisions");
        owned.registration.record(owned.lsm);
        self.newest.insert(branch, owned.lsm);
    }

    fn replace_catalog(&mut self) {
        self.catalog = BranchCheckpointCatalog::with_epoch(self.next_epoch);
        self.next_epoch = self
            .next_epoch
            .checked_add(1)
            .expect("a property replaces far fewer than 2^64 catalogs");
        let restarted = self.live.keys().copied().collect::<Vec<_>>();
        self.live.clear();
        for branch in restarted {
            self.start(branch);
        }
    }

    fn named(&self, branches: &BTreeSet<usize>) -> NamedBranches {
        NamedBranches::from_keys(branches.iter().map(|branch| self.branches[*branch].clone()))
    }

    fn sync_lifecycle(&mut self) {
        let previous = self.named(&self.replica_lifecycle);
        self.replica_lifecycle = self.owner_lifecycle.clone();
        let current = self.named(&self.replica_lifecycle);
        self.replica.follow_lifecycle(Some(&previous), &current);
    }

    /// Keep the announcement with the higher revision, whichever state it names, as the replica's
    /// lifecycle handle does.
    fn receive_announcement(&mut self, branch: usize, announcement: Announcement) {
        let newer = match self.inbox.get(&branch) {
            Some(earlier) => earlier.lsm < announcement.lsm,
            None => true,
        };
        if newer {
            self.inbox.insert(branch, announcement);
        }
    }

    fn index_of(&self, branch: &Option<BranchKey>) -> usize {
        self.branches
            .iter()
            .position(|candidate| candidate == branch)
            .expect("every planned branch is one the property drew")
    }

    fn round(&mut self, catalog_lost: bool, failures: u8) {
        if !catalog_lost {
            loop {
                let listing = self.catalog.changes_after(self.replica.cursor(), PAGE);
                let listing = through_the_wire(listing);
                if !self.replica.apply(listing) {
                    break;
                }
            }
        }
        let inbox = std::mem::take(&mut self.inbox);
        let mut announcements = HashMap::default();
        for (branch, announcement) in inbox {
            announcements.insert(
                self.branches[branch].clone(),
                AnnouncedCheckpoint {
                    state: guest_state(announcement.generation),
                    revision: rev(announcement.lsm),
                },
            );
        }
        self.replica.take_announced(announcements);
        let lifecycle = self.named(&self.replica_lifecycle);
        let steps = self.replica.plan(&lifecycle);
        assert!(
            steps.is_sorted_by(|left, right| {
                BranchKey::canonical_order(&left.branch, &right.branch).is_lt()
            }),
            "a round takes each of its branches once, in the order of their keys"
        );
        for (position, planned) in steps.into_iter().enumerate() {
            let fails = position < 8 && failures & (1 << position) != 0;
            let outcome = self.execute(&planned, fails);
            self.replica.settle(planned, outcome);
        }
    }

    /// What the replica's storage holds of `state`, one of the states `branch` had.
    fn stored(&self, branch: usize, state: RuntimeState) -> Held {
        let RuntimeState::WasmProcessor { generation, .. } = state else {
            panic!("every state of the property is guest state");
        };
        match self
            .replica_store
            .get(&StateOfBranch { branch, generation })
        {
            Some(lsm) => Held::Revision(rev(*lsm)),
            None => Held::Nothing,
        }
    }

    /// Carry out `planned` the way the replica task does: leave it to the next schedule when this
    /// node's names another state for the branch, read this node's copy when the step does not know
    /// it, fetch a newer checkpoint from the owner, and install it, unless a schedule this node
    /// installed meanwhile names another state.
    fn execute(&mut self, planned: &BranchStep, fails: bool) -> StepOutcome {
        let branch = self.index_of(&planned.branch);
        let generation = self.replica_schedule.of(branch);
        if planned.state != guest_state(generation) {
            return StepOutcome::Unscheduled;
        }
        let held = match planned.held {
            Some(held) => held,
            None => self.stored(branch, planned.state),
        };
        if fails {
            return StepOutcome::Failed(Some(held));
        }
        if held.covers(planned.target) {
            if planned.acknowledge {
                self.hear(branch, generation, held);
            }
            return StepOutcome::Settled(held);
        }
        if self.owner_schedule.of(branch) != generation {
            // An owner refuses a request for a state its schedule does not name.
            return StepOutcome::Failed(Some(held));
        }
        let Some(owned) = self.live.get(&branch) else {
            return StepOutcome::Settled(held);
        };
        if held.covers(rev(owned.lsm)) {
            return StepOutcome::Settled(held);
        }
        if let Some(installed) = &self.installed_meanwhile
            && installed.of(branch) != generation
        {
            return StepOutcome::Overtaken(held);
        }
        self.replica_store
            .insert(StateOfBranch { branch, generation }, owned.lsm);
        // A replica tells its owner of every copy it installs.
        let installed = Held::Revision(rev(owned.lsm));
        self.hear(branch, generation, installed);
        StepOutcome::Settled(installed)
    }

    /// What the replica records as held of a state never differs from what its storage holds of
    /// that state.
    fn check_held(&self) {
        for (branch, known) in &self.replica.held {
            let stored = self.stored(self.index_of(branch), known.state);
            assert_eq!(
                known.held, stored,
                "the replica's record of what it holds matches its storage"
            );
        }
    }

    /// Once the owner stops changing, the replica installs its lifecycle and every read and fetch
    /// succeeds, the replica holds the current state of every branch its lifecycle names at the
    /// owner's revision, and has told the owner so where the owner waits for it. It takes the
    /// owner's last offer before it installs the newest schedule, and nothing but that
    /// installation, or its repetition, starts another round.
    fn converge(&mut self, last_installation: LastInstallation) {
        self.sync_lifecycle();
        self.owner_installs();
        for branch in 0..PROPERTY_BRANCHES {
            self.await_replica(branch);
        }
        self.round(false, 0);
        self.check_held();
        match last_installation {
            LastInstallation::Succeeds => {}
            LastInstallation::FailsFirst => {
                self.replica_swap_fails();
                self.check_held();
            }
        }
        self.replica_installs(false, 0);
        self.check_held();
        for branch in &self.replica_lifecycle {
            let Some(owned) = self.live.get(branch) else {
                continue;
            };
            let current = guest_state(self.committed.of(*branch));
            assert_eq!(
                self.stored(*branch, current),
                Held::Revision(rev(owned.lsm)),
                "the replica holds every named branch's current state at its owner's revision"
            );
            assert!(
                !self.awaited.contains_key(branch),
                "the owner hears of every copy it waits for"
            );
        }
        assert!(
            !self.replica.awaits_schedule(),
            "a replica that installed its owner's schedule waits for no other"
        );
        // An announcement of a state that ended since can still wait. The next round drops it.
        self.round(false, 0);
        self.check_held();
        let lifecycle = self.named(&self.replica_lifecycle);
        assert_eq!(
            self.replica.plan(&lifecycle),
            Vec::new(),
            "a caught-up replica plans nothing"
        );
    }
}

#[test]
fn bolero_a_replica_catches_up_every_named_branch_with_its_owner() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            for last_installation in [LastInstallation::Succeeds, LastInstallation::FailsFirst] {
                let mut property = CatchUpProperty::new();
                property.run(Operation::decode(bytes), last_installation);
            }
        });
}
