//! Layer: test harness.
//! Owns: what a replica task plans from the owner's catalog and announcements, and the property
//! that a replica catches every branch up with its owner however catalog reads, fetches and
//! announcements are lost, repeated or reordered.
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

/// The state of a guest in its lifetime `number`. A reset starts the next one, which numbers its
/// saves from the start again.
fn guest_state(number: u64) -> RuntimeState {
    RuntimeState::WasmProcessor {
        schema: SchemaFingerprint::from_digest([7; 32]),
        generation: WasmStateGeneration::try_from(number)
            .expect("the first lifetime of a guest has number one"),
    }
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
    let known = replica
        .known
        .get(&None)
        .expect("the catalog lists the unparametrized work");
    assert_eq!(
        known.held,
        Some(Held::Revision(rev(3))),
        "a lifecycle that does not name unparametrized work never drops what this node holds of it"
    );
}

#[test]
fn a_failed_step_is_planned_again_with_what_was_learned() {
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
        replica.settle(failed, StepOutcome::Failed(Some(Held::Revision(rev(2)))));
    }

    assert_eq!(
        replica.plan(&lifecycle),
        vec![step(&acme, Some(Held::Revision(rev(2))), 4)]
    );
}

#[test]
fn a_stale_step_is_dropped_until_the_owner_lists_the_branch_again() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let entry = catalog.register(acme.clone(), state(), 2);
    let lifecycle = named(std::slice::from_ref(&acme));
    let mut replica = ReplicaBranchCheckpoints::default();
    read_catalog(&mut replica, &catalog);
    replica.follow_lifecycle(None, &lifecycle);
    for stale in replica.plan(&lifecycle) {
        replica.settle(stale, StepOutcome::Stale);
    }

    read_catalog(&mut replica, &catalog);
    assert_eq!(replica.plan(&lifecycle), Vec::new());

    entry.record(3);
    read_catalog(&mut replica, &catalog);
    assert_eq!(replica.plan(&lifecycle), vec![step(&acme, None, 3)]);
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

/// What this node holds of a branch is read from its own copy once. The task keeps it while the
/// owner's catalog does not list the branch, as after the owner started over or replaced the
/// branch's state with the same one.
#[test]
fn what_this_node_holds_outlives_the_listing_that_named_the_branch() {
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let acme = tenant("acme");
    let entry = catalog.register(acme.clone(), state(), 2);
    let lifecycle = named(std::slice::from_ref(&acme));
    let mut replica = ReplicaBranchCheckpoints::default();
    replica.follow_lifecycle(None, &lifecycle);
    read_catalog(&mut replica, &catalog);
    for planned in replica.plan(&lifecycle) {
        replica.settle(planned, StepOutcome::Settled(Held::Revision(rev(2))));
    }

    drop(entry);
    read_catalog(&mut replica, &catalog);
    assert_eq!(replica.plan(&lifecycle), Vec::new());
    let _again = catalog.register(acme.clone(), state(), 3);
    read_catalog(&mut replica, &catalog);
    assert_eq!(
        replica.plan(&lifecycle),
        vec![step(&acme, Some(Held::Revision(rev(2))), 3)]
    );

    let restarted = BranchCheckpointCatalog::with_epoch(2);
    let _restarted = restarted.register(acme.clone(), state(), 4);
    read_catalog(&mut replica, &restarted);
    assert_eq!(
        replica.plan(&lifecycle),
        vec![step(&acme, Some(Held::Revision(rev(2))), 4)]
    );

    let without_acme = named(&[]);
    replica.forget_owner();
    replica.follow_lifecycle(Some(&lifecycle), &without_acme);
    assert!(
        replica.known.is_empty(),
        "nothing is kept of a branch neither the catalog nor the lifecycle names"
    );
}

/// A replica that holds save 30 of a guest, whose owner then lists the first save of the lifetime a
/// reset started.
struct ReplicaOfResetGuest {
    replica: ReplicaBranchCheckpoints,
    branch: Option<BranchKey>,
    lifecycle: NamedBranches,
    /// The new lifetime, listed for as long as its registration lives.
    _started: CatalogRegistration,
}

impl ReplicaOfResetGuest {
    fn new() -> Self {
        let catalog = BranchCheckpointCatalog::with_epoch(1);
        let branch = tenant("acme");
        let replaced = catalog.register(branch.clone(), guest_state(1), 30);
        let lifecycle = named(std::slice::from_ref(&branch));
        let mut replica = ReplicaBranchCheckpoints::default();
        replica.follow_lifecycle(None, &lifecycle);
        read_catalog(&mut replica, &catalog);
        for planned in replica.plan(&lifecycle) {
            replica.settle(planned, StepOutcome::Settled(Held::Revision(rev(30))));
        }
        let started = catalog.register(branch.clone(), guest_state(2), 1);
        drop(replaced);
        read_catalog(&mut replica, &catalog);
        Self {
            replica,
            branch,
            lifecycle,
            _started: started,
        }
    }

    /// The step that fetches the first save of the new lifetime. This node looks at what it holds of
    /// that lifetime first.
    fn first_save(&self) -> BranchStep {
        BranchStep {
            state: guest_state(2),
            ..step(&self.branch, None, 1)
        }
    }
}

#[test]
fn a_save_of_the_lifetime_a_reset_ended_never_counts_for_the_one_it_started() {
    let mut reset = ReplicaOfResetGuest::new();
    let first_save = reset.first_save();
    assert_eq!(reset.replica.plan(&reset.lifecycle), vec![first_save]);
}

#[test]
fn an_offered_save_of_a_new_lifetime_is_fetched_before_it_is_acknowledged() {
    let mut reset = ReplicaOfResetGuest::new();
    reset.replica.take_announced(HashMap::from_iter([(
        reset.branch.clone(),
        AnnouncedCheckpoint {
            state: guest_state(2),
            revision: rev(1),
        },
    )]));
    let first_save = BranchStep {
        acknowledge: true,
        ..reset.first_save()
    };
    assert_eq!(reset.replica.plan(&reset.lifecycle), vec![first_save]);
}

#[nervix_primitives::test]
async fn a_new_lifetime_this_node_holds_nothing_of_is_lacking() {
    let mut reset = ReplicaOfResetGuest::new();
    assert_eq!(
        reset.replica.look_again_at_lacking(&reset.lifecycle).await,
        1,
        "a sync does not count a copy of the lifetime the reset ended"
    );
    let first_save = reset.first_save();
    assert_eq!(
        reset.replica.plan(&reset.lifecycle),
        vec![first_save.clone()]
    );
    reset
        .replica
        .settle(first_save, StepOutcome::Settled(Held::Revision(rev(1))));
    assert_eq!(
        reset.replica.look_again_at_lacking(&reset.lifecycle).await,
        0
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

/// One lifetime of the state of one of the property's branches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Lifetime {
    branch: usize,
    number: u64,
}

/// A checkpoint the owner offered of one of the property's branches.
#[derive(Debug, Clone, Copy)]
struct Announcement {
    lifetime: Lifetime,
    lsm: u64,
}

/// One step of a catch-up sequence, decoded from fuzz input.
#[derive(Debug, Clone, Copy)]
enum Operation {
    /// The owner starts the state of a branch, or replaces it, at the newest revision it had.
    Start(usize),
    /// The owner's state of a branch publishes a new revision.
    Publish(usize),
    /// The owner's state of a branch goes away.
    Stop(usize),
    /// A reset starts the state of a branch over, in a lifetime that numbers its revisions from the
    /// start.
    Reset(usize),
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
    /// The replica runs a round: it reads the catalog unless the read is lost, takes the
    /// announcements, and each planned step fails when its bit in `failures` is set.
    Round {
        catalog_lost: bool,
        failures: u8,
    },
}

impl Operation {
    fn decode(bytes: &[u8]) -> Vec<Self> {
        let mut operations = Vec::new();
        let mut bytes = bytes.iter().copied();
        while let Some(opcode) = bytes.next() {
            let branch = usize::from(opcode >> 4) % PROPERTY_BRANCHES;
            let operation = match opcode % 11 {
                0 => Self::Start(branch),
                1 => Self::Publish(branch),
                2 => Self::Stop(branch),
                3 => Self::ReplaceCatalog,
                4 => Self::Name(branch),
                5 => Self::Evict(branch),
                6 => Self::SyncLifecycle,
                7 => Self::Announce(branch),
                8 => Self::AnnounceStale(branch),
                9 => Self::Reset(branch),
                _ => {
                    let Some(failures) = bytes.next() else {
                        break;
                    };
                    Self::Round {
                        catalog_lost: opcode & 0x80 != 0,
                        failures,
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

/// An owner and a replica of one entity, driven through a catch-up sequence.
struct CatchUpProperty {
    branches: Vec<Option<BranchKey>>,
    catalog: BranchCheckpointCatalog,
    next_epoch: u64,
    /// The lifetime the installed schedule names for the state of each branch.
    lifetimes: [u64; PROPERTY_BRANCHES],
    /// The newest revision each branch reached on the owner in its present lifetime, which a
    /// restarted state resumes from, so the owner's revisions of a lifetime never fall.
    newest: BTreeMap<usize, u64>,
    live: BTreeMap<usize, OwnerBranch>,
    owner_lifecycle: BTreeSet<usize>,
    replica_lifecycle: BTreeSet<usize>,
    /// What the replica's stable storage holds of each lifetime.
    replica_store: BTreeMap<Lifetime, u64>,
    /// The announcements the replica received and has not taken yet.
    inbox: BTreeMap<usize, Announcement>,
    /// Every checkpoint the owner announced for each branch, newest last.
    announced: BTreeMap<usize, Vec<Announcement>>,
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
            lifetimes: [1; PROPERTY_BRANCHES],
            newest: BTreeMap::new(),
            live: BTreeMap::new(),
            owner_lifecycle: BTreeSet::new(),
            replica_lifecycle: BTreeSet::new(),
            replica_store: BTreeMap::new(),
            inbox: BTreeMap::new(),
            announced: BTreeMap::new(),
            replica: ReplicaBranchCheckpoints::default(),
        }
    }

    fn run(&mut self, operations: Vec<Operation>) {
        for operation in operations {
            self.apply(operation);
            self.check_held();
        }
        self.converge();
    }

    fn apply(&mut self, operation: Operation) {
        match operation {
            Operation::Start(branch) => self.start(branch),
            Operation::Publish(branch) => self.publish(branch),
            Operation::Stop(branch) => {
                self.live.remove(&branch);
            }
            Operation::Reset(branch) => self.reset(branch),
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
                        lifetime: self.lifetime(branch),
                        lsm: owned.lsm,
                    };
                    self.receive_announcement(announcement);
                    self.announced.entry(branch).or_default().push(announcement);
                }
            }
            Operation::AnnounceStale(branch) => {
                let stale = match self.announced.get(&branch) {
                    Some(announcements) => announcements.first().copied(),
                    None => None,
                };
                if let Some(stale) = stale {
                    self.receive_announcement(stale);
                }
            }
            Operation::Round {
                catalog_lost,
                failures,
            } => self.round(catalog_lost, failures),
        }
    }

    fn start(&mut self, branch: usize) {
        let lsm = match self.newest.get(&branch) {
            Some(newest) => *newest,
            None => 0,
        };
        let state = guest_state(self.lifetimes[branch]);
        let registration = self
            .catalog
            .register(self.branches[branch].clone(), state, lsm);
        self.live.insert(branch, OwnerBranch { lsm, registration });
    }

    /// The present lifetime of the state of `branch`.
    fn lifetime(&self, branch: usize) -> Lifetime {
        Lifetime {
            branch,
            number: self.lifetimes[branch],
        }
    }

    fn reset(&mut self, branch: usize) {
        self.lifetimes[branch] = self.lifetimes[branch]
            .checked_add(1)
            .expect("a property starts far fewer than 2^64 lifetimes");
        self.newest.remove(&branch);
        if self.live.contains_key(&branch) {
            self.start(branch);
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

    /// Leave `announcement` with the replica, which keeps the highest revision it was offered of a
    /// branch until its next round.
    fn receive_announcement(&mut self, announcement: Announcement) {
        let branch = announcement.lifetime.branch;
        let newest = match self.inbox.get(&branch) {
            Some(earlier) if earlier.lsm >= announcement.lsm => *earlier,
            _ => announcement,
        };
        self.inbox.insert(branch, newest);
    }

    fn index_of(&self, branch: &Option<BranchKey>) -> usize {
        self.branches
            .iter()
            .position(|candidate| candidate == branch)
            .expect("every planned branch is one the property drew")
    }

    /// The lifetime `state` of `branch` belongs to.
    fn lifetime_of(&self, branch: &Option<BranchKey>, state: RuntimeState) -> Lifetime {
        let RuntimeState::WasmProcessor { generation, .. } = state else {
            panic!("the property's branches keep guest state");
        };
        Lifetime {
            branch: self.index_of(branch),
            number: generation.into(),
        }
    }

    /// What the replica's stable storage holds of `lifetime`.
    fn stored(&self, lifetime: Lifetime) -> Held {
        match self.replica_store.get(&lifetime) {
            Some(lsm) => Held::Revision(rev(*lsm)),
            None => Held::Nothing,
        }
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
        for (branch, Announcement { lifetime, lsm }) in inbox {
            announcements.insert(
                self.branches[branch].clone(),
                AnnouncedCheckpoint {
                    state: guest_state(lifetime.number),
                    revision: rev(lsm),
                },
            );
        }
        self.replica.take_announced(announcements);
        let lifecycle = self.named(&self.replica_lifecycle);
        let steps = self.replica.plan(&lifecycle);
        for (position, planned) in steps.into_iter().enumerate() {
            let fails = position < 8 && failures & (1 << position) != 0;
            let outcome = self.execute(&planned, fails);
            self.replica.settle(planned, outcome);
        }
    }

    /// Carry out `planned` the way the replica task does: drop a step of a lifetime the schedule
    /// does not name, read this node's copy when the step does not know it, fetch a newer
    /// checkpoint from the owner, and install it.
    fn execute(&mut self, planned: &BranchStep, fails: bool) -> StepOutcome {
        let lifetime = self.lifetime_of(&planned.branch, planned.state);
        if lifetime != self.lifetime(lifetime.branch) {
            return StepOutcome::Stale;
        }
        let held = match planned.held {
            Some(held) => held,
            None => self.stored(lifetime),
        };
        if fails {
            return StepOutcome::Failed(Some(held));
        }
        if held.covers(planned.target) {
            return StepOutcome::Settled(held);
        }
        let Some(owned) = self.live.get(&lifetime.branch) else {
            return StepOutcome::Settled(held);
        };
        if held.covers(rev(owned.lsm)) {
            return StepOutcome::Settled(held);
        }
        self.replica_store.insert(lifetime, owned.lsm);
        StepOutcome::Settled(Held::Revision(rev(owned.lsm)))
    }

    /// What the replica records as held of a state never differs from what its storage holds of
    /// that state.
    fn check_held(&self) {
        for (branch, known) in &self.replica.known {
            let Some(held) = known.held else {
                continue;
            };
            assert_eq!(
                held,
                self.stored(self.lifetime_of(branch, known.state)),
                "the replica's record of what it holds matches its storage"
            );
        }
    }

    /// Once the owner stops changing, the replica installs its lifecycle and every read and fetch
    /// succeeds, the replica holds every branch its lifecycle names at the revision the owner
    /// reached in the branch's present lifetime.
    fn converge(&mut self) {
        self.sync_lifecycle();
        for _ in 0..3 {
            self.round(false, 0);
            self.check_held();
        }
        for branch in &self.replica_lifecycle {
            let Some(owned) = self.live.get(branch) else {
                continue;
            };
            assert_eq!(
                self.stored(self.lifetime(*branch)),
                Held::Revision(rev(owned.lsm)),
                "the replica holds every named branch at its owner's revision"
            );
        }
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
            let mut property = CatchUpProperty::new();
            property.run(Operation::decode(bytes));
        });
}
