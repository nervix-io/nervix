//! What counts as held by the replicas of a unit that took a branch over.
//!
//! Layer: test harness.
//! - **Owns.** Tests of what each replica has to confirm before a branch counts as held, of which
//!   copies a wait has the replicas report, of what a changed schedule does to an earlier answer,
//!   and the claiming unit these tests and the model check of the wait share.
//! - **Depends on.** The production routing owner, branch lifecycle, catalog and state assignment of
//!   one unit.
//! - **Must not know.** Who held a branch before, how a holder is asked to forget one, how a copy
//!   reaches a replica, or how a schedule is committed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::pin;

use meticulous::ResultExt as _;
use nervix_interconnect::RuntimeState;
use nervix_models::{
    CheckpointLineage, CheckpointRevision, ModelKind, ModelName, SchemaFingerprint, Unit,
};
use nervix_primitives::{publication::ArcSwapOption, sync::StdArc};

use super::*;
use crate::runtime::{
    CheckpointOwners, ReplicatedDeduplicatorState, ScheduledStateAssignment,
    ScheduledStateIdentity, SharedStateAssignment,
    branch_checkpoint_catalog::CatalogRegistration,
    test_fixtures::{domain, named, string_branch_key},
};

/// The node that runs the claiming unit.
pub(super) const LOCAL: &str = "node-1";

/// The nodes that can keep copies of the unit's state.
pub(super) const REPLICA: &str = "node-2";
pub(super) const OTHER_REPLICA: &str = "node-3";

/// The first list of branches that names the branches of these tests.
pub(super) const NAMING: u64 = 5;

/// The revision of the state a branch of these tests was taken over at.
pub(super) const CLAIMED: u64 = 3;

/// The owner history the unit runs in.
const HISTORY: CheckpointLineage = CheckpointLineage::new(0);

fn schema() -> SchemaFingerprint {
    SchemaFingerprint::from_digest([7; 32])
}

pub(super) fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).expect("one field forms a branch key")
}

/// The placement of the list of the unit's branches.
pub(super) fn list() -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: HISTORY.into(),
        domain: domain("payments"),
        kind: ModelKind::Deduplicator,
        identifier: named::<ModelName>("unique"),
        unit: Unit::partition(5),
        branch_key: None,
        state: RuntimeState::BranchLru { schema: schema() },
    }
}

/// The placement of the state the unit keeps for the branch of `key`.
pub(super) fn state_of(key: &BranchKey) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        branch_key: Some(key.clone()),
        state: RuntimeState::Deduplicator { schema: schema() },
        ..list()
    }
}

/// The branch of `key`, which the unit took over and its lists name since [`NAMING`].
pub(super) fn taken_over(key: &BranchKey) -> TakenOver {
    TakenOver::branch(list(), NAMING, key.clone())
}

/// `replicas`, as the answer to who has something the unit took over.
pub(super) fn held_by(replicas: &[&str]) -> HeldBy {
    HeldBy::Replicas(ConfirmedReplicas {
        unit: list(),
        replicas: replicas.iter().map(|replica| named(replica)).collect(),
    })
}

/// The partition of a deduplicator that takes branches over, on the node that owns it.
pub(super) struct ClaimingUnit {
    routes: StateReplicationRouting,
    assignment: SharedStateAssignment,
    announcements: watch::Sender<u64>,
    lifecycle: Arc<ReplicatedBranchLifecycle>,
}

/// A branch of the unit whose state replicas can copy, until it is dropped.
pub(super) struct PublishedBranch {
    key: BranchKey,
    registration: CatalogRegistration,
}

impl PublishedBranch {
    /// The branch publishes revision `lsm` of its state.
    pub(super) fn publish(&self, lsm: u64) {
        self.registration.record(lsm);
    }
}

impl ClaimingUnit {
    /// The unit while the schedule keeps a copy of its state on each of `replicas`. Its branches
    /// keep a state that replicas copy.
    pub(super) fn with_replicas(replicas: &[&str]) -> Self {
        let unit = Self::without_branch_states(replicas);
        unit.lifecycle.note_published_branch_state();
        unit
    }

    /// The unit while no branch of it published a state yet.
    fn without_branch_states(replicas: &[&str]) -> Self {
        let assignment: SharedStateAssignment = Arc::new(ArcSwapOption::empty());
        let (announcements, _) = watch::channel(0);
        let unit = Self {
            routes: StateReplicationRouting::default(),
            assignment,
            announcements,
            lifecycle: Arc::new(ReplicatedBranchLifecycle::default()),
        };
        unit.routes
            .register_unit_assignment(&list().unit_ref(), &unit.assignment);
        unit.schedule(LOCAL, replicas);
        unit.routes.install(
            list(),
            unit.assignment.clone(),
            ReplicatedState::BranchLru(unit.lifecycle.clone()),
        );
        unit
    }

    /// Installs a schedule that gives the unit to `owner`, with a copy of its state on each of
    /// `replicas`.
    pub(super) fn schedule(&self, owner: &str, replicas: &[&str]) {
        let owner = named::<ClusterNodeName>(owner);
        self.assignment
            .store(Some(StdArc::new(ScheduledStateAssignment {
                checkpoint_lineage: HISTORY,
                identity: ScheduledStateIdentity {
                    schema_fingerprint: schema(),
                    inferencer_model: None,
                    wasm_state_generations: None,
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(owner.clone()),
                    executors: BTreeSet::from([owner]),
                    replicas: replicas.iter().map(|replica| named(replica)).collect(),
                }),
            })));
        self.announcements.send_modify(|published| *published += 1);
    }

    /// Begins the branch of `key`, whose state is at revision `lsm`.
    pub(super) fn begin(&self, key: &BranchKey, lsm: u64) -> PublishedBranch {
        let placement = state_of(key);
        let state = ReplicatedDeduplicatorState::new(placement.clone(), None)
            .assured("an empty deduplicator state initializes");
        self.routes.install(
            placement.clone(),
            self.assignment.clone(),
            ReplicatedState::Deduplicator(Arc::new(state)),
        );
        PublishedBranch {
            key: key.clone(),
            registration: self.lifecycle.catalog().register(
                Some(key.clone()),
                placement.state,
                lsm,
            ),
        }
    }

    /// Ends `branch` as its expiry does, which takes its state from the replicas' reach.
    pub(super) fn end(&self, branch: PublishedBranch) {
        self.routes.retire(&state_of(&branch.key));
        drop(branch);
    }

    /// Takes the word of `replica` that it stored revision `lsm` of the state `placement` places.
    pub(super) fn stored_by(&self, replica: &str, placement: &RuntimeStatePlacement, lsm: u64) {
        let revision = CheckpointRevision::new(HISTORY, lsm);
        self.routes
            .acknowledge(placement, &named(replica), revision);
    }

    /// Whether the replicas are asked to report the copy they have of the branch of `key`.
    fn is_awaited(&self, key: &BranchKey) -> bool {
        let newest = self.lifecycle.catalog().newest(&Some(key.clone()));
        newest.expect("the unit has the branch").awaited
    }

    /// The unit's replicas, as the node that runs the unit follows them.
    pub(super) fn replicas(&self) -> UnitReplicas<'_> {
        UnitReplicas {
            routing: &self.routes,
            local: named(LOCAL),
        }
    }

    /// The announcements of every schedule the node installs.
    pub(super) fn schedules(&self) -> watch::Receiver<u64> {
        self.announcements.subscribe()
    }

    #[cfg(feature = "shuttle")]
    pub(super) fn lifecycle(&self) -> &ReplicatedBranchLifecycle {
        &self.lifecycle
    }
}

/// A replica that is promoted goes on with the branches its list names, each from the copy it has.
/// So it needs both, and so does every other replica: any of them can be the one that goes on.
#[nervix_primitives::test]
async fn a_branch_is_held_once_each_replica_has_the_list_that_names_it_and_its_state() {
    let unit = ClaimingUnit::with_replicas(&[REPLICA, OTHER_REPLICA]);
    let acme = tenant("acme");
    let _branch = unit.begin(&acme, CLAIMED);
    let taken = taken_over(&acme);
    let replicas = unit.replicas();
    let ended = CancellationToken::new();
    let mut wait =
        pin!(replicas.until_they_hold(&taken, WhileMissing::Wait, unit.schedules(), &ended));
    for (replica, placement, lsm) in [
        (REPLICA, state_of(&acme), CLAIMED),
        (REPLICA, list(), NAMING - 1),
        (REPLICA, list(), NAMING),
        (OTHER_REPLICA, list(), NAMING + 1),
        (OTHER_REPLICA, state_of(&acme), CLAIMED - 1),
    ] {
        unit.stored_by(replica, &placement, lsm);
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        assert_eq!(replicas.holding_now(&taken), None);
    }

    unit.stored_by(OTHER_REPLICA, &state_of(&acme), CLAIMED + 1);

    let held = held_by(&[REPLICA, OTHER_REPLICA]);
    assert_eq!(wait.await, Some(held.clone()));
    assert_eq!(replicas.holding_now(&taken), Some(held));
}

/// A unit without replicas is as safe as its node's disk, before a takeover and after it.
#[nervix_primitives::test]
async fn a_unit_without_replicas_waits_for_nobody() {
    let unit = ClaimingUnit::with_replicas(&[]);
    let acme = tenant("acme");
    let _branch = unit.begin(&acme, CLAIMED);

    assert_eq!(
        unit.replicas().holding_now(&taken_over(&acme)),
        Some(held_by(&[]))
    );
}

/// The branches of a junction keep nothing that a replica could copy. So nothing of a branch is
/// lost with its unit, and no replica has to know of it before its former holder forgets it.
#[nervix_primitives::test]
async fn a_unit_whose_branches_keep_no_state_waits_for_nobody() {
    let unit = ClaimingUnit::without_branch_states(&[REPLICA]);

    assert_eq!(
        unit.replicas().holding_now(&taken_over(&tenant("acme"))),
        Some(HeldBy::Nobody)
    );
}

/// A branch that was taken over before it had anything to keep has no copy a replica could store.
/// The list that names it is all a promoted replica needs.
#[nervix_primitives::test]
async fn a_branch_that_published_nothing_needs_only_the_list_that_names_it() {
    let unit = ClaimingUnit::with_replicas(&[REPLICA]);
    let acme = tenant("acme");
    let _branch = unit.begin(&acme, 0);
    let taken = taken_over(&acme);
    assert_eq!(unit.replicas().holding_now(&taken), None);

    unit.stored_by(REPLICA, &list(), NAMING);

    assert_eq!(
        unit.replicas().holding_now(&taken),
        Some(held_by(&[REPLICA]))
    );
}

/// A branch in use publishes a newer copy whenever its replicas took one. Whoever asked them for the
/// newest one, in a wait or time and again, would trail it for good, although every replica has the
/// branch as it was taken over.
#[nervix_primitives::test]
async fn the_replicas_need_the_copy_a_branch_was_taken_over_with_however_busy_the_branch_is() {
    let unit = ClaimingUnit::with_replicas(&[REPLICA]);
    let acme = tenant("acme");
    let branch = unit.begin(&acme, CLAIMED);
    branch.publish(CLAIMED + 1);
    let taken = taken_over(&acme);
    let replicas = unit.replicas();
    let ended = CancellationToken::new();
    let mut wait =
        pin!(replicas.until_they_hold(&taken, WhileMissing::Wait, unit.schedules(), &ended));
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    branch.publish(CLAIMED + 2);
    unit.stored_by(REPLICA, &list(), NAMING);
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    assert_eq!(replicas.holding_now(&taken), None);
    branch.publish(CLAIMED + 3);
    unit.stored_by(REPLICA, &state_of(&acme), CLAIMED);

    let held = held_by(&[REPLICA]);
    assert_eq!(replicas.holding_now(&taken), Some(held.clone()));
    assert_eq!(wait.await, Some(held));
}

/// A replica can have a branch's copy although this node never heard of it: either server may have
/// started again since. It then reports the copy only when it is asked, which the unit does until it
/// knows that every replica has the branch.
#[nervix_primitives::test]
async fn the_replicas_are_asked_for_a_branch_the_unit_waits_for_until_they_have_it() {
    let unit = ClaimingUnit::with_replicas(&[REPLICA]);
    let [acme, beta] = ["acme", "beta"].map(tenant);
    let _branches = [&acme, &beta].map(|key| unit.begin(key, CLAIMED));
    let taken = taken_over(&acme);
    let replicas = unit.replicas();
    let ended = CancellationToken::new();
    let mut wait =
        pin!(replicas.until_they_hold(&taken, WhileMissing::Wait, unit.schedules(), &ended));

    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    assert!(unit.is_awaited(&acme));
    assert!(!unit.is_awaited(&beta), "nobody waits for this branch");

    unit.stored_by(REPLICA, &list(), NAMING);
    unit.stored_by(REPLICA, &state_of(&acme), CLAIMED);
    assert_eq!(wait.await, Some(held_by(&[REPLICA])));
    assert!(!unit.is_awaited(&acme));
}

/// The answer to a holder's offer waits for nothing, so what it asks the replicas stands until a
/// later look finds that they have the branch.
#[nervix_primitives::test]
async fn a_look_that_finds_the_branch_with_every_replica_ends_the_question() {
    let unit = ClaimingUnit::with_replicas(&[REPLICA]);
    let acme = tenant("acme");
    let _branch = unit.begin(&acme, CLAIMED);
    let taken = taken_over(&acme);
    let replicas = unit.replicas();
    assert_eq!(replicas.look_for(&taken), None);
    assert!(!unit.is_awaited(&acme), "a look asks nothing");

    replicas.ask_about(&taken);
    unit.stored_by(REPLICA, &list(), NAMING);
    assert_eq!(replicas.look_for(&taken), None);
    assert!(unit.is_awaited(&acme));

    unit.stored_by(REPLICA, &state_of(&acme), CLAIMED);
    assert_eq!(replicas.look_for(&taken), Some(held_by(&[REPLICA])));
    assert!(!unit.is_awaited(&acme));
    replicas.ask_about(&taken);
    assert!(
        !unit.is_awaited(&acme),
        "a branch that every replica has needs no question"
    );
}

/// Several tasks can wait for one branch. One of them can take the question back only after the
/// schedule has replaced the replica that had answered, and after another one has asked the new
/// replica. The new one still has to answer then.
#[nervix_primitives::test]
async fn a_question_taken_back_too_late_is_asked_again() {
    let unit = ClaimingUnit::with_replicas(&[REPLICA]);
    let acme = tenant("acme");
    let _branch = unit.begin(&acme, CLAIMED);
    let taken = taken_over(&acme);
    let replicas = unit.replicas();
    unit.stored_by(REPLICA, &list(), NAMING);
    unit.stored_by(REPLICA, &state_of(&acme), CLAIMED);
    assert_eq!(replicas.holding_now(&taken), Some(held_by(&[REPLICA])));

    unit.schedule(LOCAL, &[OTHER_REPLICA]);
    replicas.ask_about(&taken);
    replicas.end_question(&taken);
    assert!(unit.is_awaited(&acme));

    unit.stored_by(OTHER_REPLICA, &list(), NAMING);
    unit.stored_by(OTHER_REPLICA, &state_of(&acme), CLAIMED);
    replicas.end_question(&taken);
    assert!(!unit.is_awaited(&acme));
}

/// The end of one wait, which can come late, leaves the question to another one for the same
/// branch.
#[nervix_primitives::test]
async fn a_wait_that_ends_without_an_answer_leaves_the_question_to_the_others() {
    let unit = ClaimingUnit::with_replicas(&[REPLICA]);
    let acme = tenant("acme");
    let _branch = unit.begin(&acme, CLAIMED);
    let taken = taken_over(&acme);
    let replicas = unit.replicas();
    let [ending, lasting] = [(); 2].map(|()| CancellationToken::new());
    let mut first =
        pin!(replicas.until_they_hold(&taken, WhileMissing::Wait, unit.schedules(), &ending));
    let mut second =
        pin!(replicas.until_they_hold(&taken, WhileMissing::Wait, unit.schedules(), &lasting));
    assert!(futures_util::poll!(first.as_mut()).is_pending());
    assert!(futures_util::poll!(second.as_mut()).is_pending());

    ending.cancel();
    assert_eq!(first.await, None);
    assert!(unit.is_awaited(&acme));

    unit.stored_by(REPLICA, &list(), NAMING);
    unit.stored_by(REPLICA, &state_of(&acme), CLAIMED);
    assert_eq!(second.await, Some(held_by(&[REPLICA])));
    assert!(!unit.is_awaited(&acme));
}

/// The unit can end the branch it took over, or replace its state, while its replicas still copy it.
/// A task that waits for this branch alone goes on: whatever brings the branch back tells it. One
/// that has other branches to settle after this one goes on to those.
#[nervix_primitives::test]
async fn a_branch_that_is_gone_ends_only_a_wait_that_holds_something_up() {
    let unit = ClaimingUnit::with_replicas(&[REPLICA]);
    let acme = tenant("acme");
    let branch = unit.begin(&acme, CLAIMED);
    let taken = taken_over(&acme);
    let replicas = unit.replicas();
    let ended = CancellationToken::new();
    let mut patient =
        pin!(replicas.until_they_hold(&taken, WhileMissing::Wait, unit.schedules(), &ended));
    let mut hurried =
        pin!(replicas.until_they_hold(&taken, WhileMissing::GiveUp, unit.schedules(), &ended));
    assert!(futures_util::poll!(patient.as_mut()).is_pending());
    assert!(futures_util::poll!(hurried.as_mut()).is_pending());

    unit.end(branch);
    unit.stored_by(REPLICA, &list(), NAMING);

    assert_eq!(hurried.await, None);
    assert!(futures_util::poll!(patient.as_mut()).is_pending());

    // The branch is back with the state another step of the unit gave it. The list that names it
    // now is a later one, and the replica takes that list before the state.
    let _branch = unit.begin(&acme, 1);
    unit.stored_by(REPLICA, &list(), NAMING + 1);
    assert!(futures_util::poll!(patient.as_mut()).is_pending());
    unit.stored_by(REPLICA, &state_of(&acme), 1);
    assert_eq!(patient.await, Some(held_by(&[REPLICA])));
}

/// The node that owned the unit until now can still run it for a moment. The unit's next owner may
/// lack the branch then, so what this node's replicas once confirmed counts no more.
#[nervix_primitives::test]
async fn a_node_that_lost_the_unit_gets_no_answer() {
    let unit = ClaimingUnit::with_replicas(&[REPLICA]);
    let acme = tenant("acme");
    let _branch = unit.begin(&acme, CLAIMED);
    let taken = taken_over(&acme);
    unit.stored_by(REPLICA, &list(), NAMING);
    unit.stored_by(REPLICA, &state_of(&acme), CLAIMED);
    let replicas = unit.replicas();
    let Some(HeldBy::Replicas(confirmed)) = replicas.holding_now(&taken) else {
        panic!("the unit's one replica has the branch");
    };

    unit.schedule(OTHER_REPLICA, &[REPLICA]);

    assert_eq!(replicas.holding_now(&taken), None);
    assert!(!replicas.are_still(&confirmed));
}

/// A forget waiting for a replica must return to its claimant when Raft gives the unit to another
/// owner, which will check its own replicas before settling it.
#[nervix_primitives::test]
async fn a_wait_ends_when_its_node_loses_the_unit() {
    let unit = ClaimingUnit::with_replicas(&[REPLICA]);
    let acme = tenant("acme");
    let _branch = unit.begin(&acme, CLAIMED);
    let taken = taken_over(&acme);
    let replicas = unit.replicas();
    let ended = CancellationToken::new();
    let mut wait =
        pin!(replicas.until_they_hold(&taken, WhileMissing::Wait, unit.schedules(), &ended,));
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    unit.schedule(OTHER_REPLICA, &[REPLICA]);

    assert_eq!(wait.await, None);
}

/// An answer stays good while the unit has no other replica than those it names, also when it has
/// fewer. A replica that came since may have nothing of the branch.
#[nervix_primitives::test]
async fn an_answer_counts_until_the_unit_gets_another_replica() {
    let unit = ClaimingUnit::with_replicas(&[REPLICA, OTHER_REPLICA]);
    let acme = tenant("acme");
    let _branch = unit.begin(&acme, CLAIMED);
    let taken = taken_over(&acme);
    for replica in [REPLICA, OTHER_REPLICA] {
        unit.stored_by(replica, &list(), NAMING);
        unit.stored_by(replica, &state_of(&acme), CLAIMED);
    }
    let replicas = unit.replicas();
    let Some(HeldBy::Replicas(confirmed)) = replicas.holding_now(&taken) else {
        panic!("both replicas have the branch");
    };

    unit.schedule(LOCAL, &[OTHER_REPLICA]);
    assert!(replicas.are_still(&confirmed));

    unit.schedule(LOCAL, &[OTHER_REPLICA, "node-4"]);
    assert!(!replicas.are_still(&confirmed));
    assert_eq!(replicas.holding_now(&taken), None);
}

/// One request can have a holder forget several branches. It may be sent only while each replica the
/// unit has confirmed all of them. One without anything to keep needs nobody.
#[test]
fn several_branches_are_held_by_the_replicas_that_have_each_of_them() {
    let both = held_by(&[REPLICA, OTHER_REPLICA]);
    let one = held_by(&[REPLICA]);

    assert_eq!(both.clone().along_with(one.clone()), one);
    assert_eq!(one.clone().along_with(both.clone()), one);
    assert_eq!(both.clone().along_with(HeldBy::Nobody), both);
    assert_eq!(HeldBy::Nobody.along_with(both.clone()), both);
}

/// A follow-up replica wait with a branch-end watch ends with [`HeldBy::Nobody`] once the branch
/// is missing from the catalog AND no partition table names it any more, in either order, while a
/// temporary absence during a state replacement (where the partition still names the branch) keeps
/// waiting for the replacement state.
#[nervix_primitives::test]
async fn a_missing_branch_wait_ends_once_no_partition_names_it_but_waits_through_a_state_replacement()
 {
    let unit = ClaimingUnit::with_replicas(&[REPLICA]);
    let replicas = unit.replicas();
    let ended = CancellationToken::new();

    // Case 1: State replacement (WASM reset) — branch temporarily leaves catalog while partition
    // still names it (`flag = false`). Wait must stay pending until replacement state confirms.
    let acme = tenant("acme");
    let acme_taken = taken_over(&acme);
    let first = unit.begin(&acme, CLAIMED);
    let (_replace_tx, replace_rx) = watch::channel(false);
    let mut replace_wait = pin!(replicas.until_they_hold_with_end(
        &acme_taken,
        WhileMissing::Wait,
        unit.schedules(),
        BranchEndSource::Flag(replace_rx),
        &ended,
    ));
    assert!(futures_util::poll!(replace_wait.as_mut()).is_pending());
    unit.end(first);
    assert!(
        futures_util::poll!(replace_wait.as_mut()).is_pending(),
        "a state replacement while the partition keeps the branch must keep waiting"
    );
    let _replacement = unit.begin(&acme, 1);
    unit.stored_by(REPLICA, &list(), NAMING + 1);
    assert!(futures_util::poll!(replace_wait.as_mut()).is_pending());
    unit.stored_by(REPLICA, &state_of(&acme), 1);
    assert_eq!(replace_wait.await, Some(held_by(&[REPLICA])));

    // Case 2: Catalog drops branch first, then partition table removes it.
    let beta = tenant("beta");
    let beta_taken = taken_over(&beta);
    let beta_branch = unit.begin(&beta, CLAIMED);
    let (beta_tx, beta_rx) = watch::channel(false);
    let mut beta_wait = pin!(replicas.until_they_hold_with_end(
        &beta_taken,
        WhileMissing::Wait,
        unit.schedules(),
        BranchEndSource::Flag(beta_rx),
        &ended,
    ));
    assert!(futures_util::poll!(beta_wait.as_mut()).is_pending());
    unit.end(beta_branch);
    assert!(futures_util::poll!(beta_wait.as_mut()).is_pending());
    beta_tx.send_replace(true);
    assert_eq!(beta_wait.await, Some(HeldBy::Nobody));

    // Case 3: Partition table removes branch first, then catalog drops it.
    let gamma = tenant("gamma");
    let gamma_taken = taken_over(&gamma);
    let gamma_branch = unit.begin(&gamma, CLAIMED);
    let (gamma_tx, gamma_rx) = watch::channel(false);
    let mut gamma_wait = pin!(replicas.until_they_hold_with_end(
        &gamma_taken,
        WhileMissing::Wait,
        unit.schedules(),
        BranchEndSource::Flag(gamma_rx),
        &ended,
    ));
    assert!(futures_util::poll!(gamma_wait.as_mut()).is_pending());
    gamma_tx.send_replace(true);
    assert!(
        futures_util::poll!(gamma_wait.as_mut()).is_pending(),
        "the wait must not end while the catalog still holds a live branch"
    );
    unit.end(gamma_branch);
    assert_eq!(gamma_wait.await, Some(HeldBy::Nobody));
}
