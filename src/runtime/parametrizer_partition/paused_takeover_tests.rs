//! What the partitions of a paused domain do with their branches: the copies they make of
//! themselves while keys move between them, and whom they remove.
//!
//! Layer: test harness.
//! - **Owns.** What a backup with a pause relies on: between them, the copies of two partitions
//!   hold every branch either had when the pause began, whatever takes a key over meanwhile. That a
//!   takeover under way holds a copy back no longer than its current key, and that none begins
//!   during the copy. That a pause without a copy holds no key back. That the change goes on as soon
//!   as the domain runs again, and that neither the pause nor its end moves a partition's own scans.
//!   That a partition removes no branch while the domain's units rest, and makes up for it afterwards.
//! - **Depends on.** The production schedule application, partition owner services, the steps of a
//!   paused domain's drain and the domain status and capture this node has installed.
//! - **Must not know.** How a backup pauses a domain or asks its nodes for copies, how a relay or
//!   processor unit moves the state of a key, or what a resting unit holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, pin::pin, time::Duration};

use ahash::HashSet;
use futures_util::FutureExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::PausedDrainStep;
use nervix_models::DomainStatus;
use nervix_primitives::time::{sleep, timeout};
use nonzero_ext::nonzero;

use super::{
    tests::{at, ordered, tenant},
    transition_tests::{
        HANG_GUARD, KeyToMove, TestNode, changed_epoch, direct, first_epoch, let_others_wait,
        moved_tenants, parametrizer_node, scheduled, with_partition_on,
    },
    *,
};
use crate::runtime::{
    branch_lru_state::decode_branch_lru_snapshot,
    test_fixtures::{SilentOwner, domain, install_test_domain_status, unpaced_domain_state},
};

/// How often a partition of a node with default settings scans its branches and takes keys over.
pub(super) const SCAN_INTERVAL: Duration = Duration::from_secs(30);

/// The runtime revision whose application paused the domain. The schedules of these tests are
/// applied without one, so nothing let the units run on since.
const PAUSED_AT: u64 = 1;

/// How the units of a paused domain that rested on a node come to run on.
#[derive(Clone, Copy, Debug)]
enum RestEnd {
    /// The domain's drain goes back a step, for a record that waits for a state.
    DrainGoesBack,
    /// The domain runs again.
    PauseEnds,
}

/// The branches named by the copy a backup makes now of partition `unit`, which `runtime` owns.
pub(super) async fn copied_branches(runtime: &Runtime, unit: Unit) -> HashSet<BranchKey> {
    let copied = runtime
        .checkpoint_parametrizer_partition(&parametrizer_node().in_domain(&domain("default")), unit)
        .await
        .assured("this node owns the partition");
    let entries = decode_branch_lru_snapshot(&copied.payload)
        .assured("the copy holds the owner's own encoding");
    let mut branches = HashSet::default();
    for entry in entries {
        branches.insert(entry.key.assured("a partition holds the branches of keys"));
    }
    branches
}

impl TestNode {
    /// Installs that the domain is now `status`, as this node does when a backup pauses the domain
    /// and when the pause ends.
    fn install_status(&self, status: DomainStatus) {
        install_test_domain_status(&self.runtime, &domain("default"), status);
    }

    /// Begins `step` of the drain that the change behind the domain's pause waits for.
    fn begin_drain_step(&self, step: PausedDrainStep) {
        self.runtime
            .begin_paused_drain_step(&domain("default"), PAUSED_AT, step, &[]);
    }

    /// What the domain's clock says now.
    fn now(&self) -> Timestamp {
        self.runtime
            .bind_domain_clock(&domain("default"))
            .assured("a running domain has its clock")
            .snapshot()
            .assured("a running domain's clock can be read")
            .now()
    }

    /// Installs the pause of a backup and begins the copy the backup asks this node for.
    fn pause_and_begin_copy(&self) {
        self.install_status(DomainStatus::Paused);
        self.runtime
            .hold_domain_for_capture(&domain("default"))
            .assured("this node has the domain");
    }

    /// The branches named by the copy a backup makes of partition `unit` now.
    async fn copied_branches(&self, unit: Unit) -> HashSet<BranchKey> {
        copied_branches(&self.runtime, unit).await
    }

    /// Begins the branch of `key` in partition `unit` without asking any other partition.
    async fn begin_branch(&self, unit: Unit, key: &BranchKey, accepted_at: Timestamp) {
        TestBranchPartition {
            service: self.service(unit),
        }
        .place(key, accepted_at)
        .await;
    }
}

impl KeyToMove {
    /// Starts a node where the key's former partition holds its branch and every partition keeps its
    /// own scans and claims.
    pub(super) async fn start_with_maintenance() -> (TestNode, Self) {
        let (from, to) = (direct(4), direct(8));
        let (holder, claimant) = (Unit::partition(1), Unit::partition(5));
        let key = moved_tenants(from, holder, to, claimant)
            .next()
            .assured("some tenant of ten thousand moves between the two partitions");
        let epoch = changed_epoch(from, to);
        let node = TestNode::start().await;
        assert_eq!(
            node.runtime.inner.branch_expiration_scan_interval, SCAN_INTERVAL,
            "the test counts its time in scans"
        );
        node.apply(&scheduled(&first_epoch(from))).await;
        node.begin_branch(holder, &key, node.now()).await;
        node.apply_and_maintain(&scheduled(&epoch)).await;
        node.activate().await;
        (
            node,
            Self {
                key,
                holder,
                claimant,
                epoch,
            },
        )
    }

    /// Has the key's new partition take the key over, but not yet ask the former one to forget it.
    pub(super) async fn is_taken_over_but_not_forgotten(&self, node: &TestNode) {
        let current = node.service(self.claimant);
        let turn = current.claims.lock().await;
        node.runtime
            .claim_partition_key(&current, &turn, &ordered(&self.key), None)
            .await
            .assured("the former partition answers")
            .assured("the former partition holds the key");
    }

    /// Asserts that the key's new partition alone holds its branch and nothing is left to move.
    pub(super) async fn has_moved(&self, node: &TestNode) {
        assert!(
            !node.holds(self.holder, &self.key).await,
            "the former partition forgot the branch"
        );
        assert!(
            node.holds(self.claimant, &self.key).await,
            "the new partition holds the branch"
        );
        assert_eq!(
            node.pending(&self.epoch),
            0,
            "no partition holds a key to move"
        );
    }

    /// Ends the pause and runs the claimant's maintenance once, which ends the move.
    async fn moves_once_the_domain_runs_again(&self, node: &TestNode) {
        node.install_status(DomainStatus::Running);
        node.take_keys_over(self.claimant).await;
        self.has_moved(node).await;
        assert_eq!(node.reported_branches(), 1, "the branch counts once");
    }
}

/// A backup copies the partition a key moves to, then that partition takes the key over, then the
/// backup copies the former one. The key must not have left by then: the first copy lacks it.
#[nervix_primitives::test]
async fn a_key_taken_over_between_two_copies_of_a_paused_domain_is_in_the_second() {
    let (node, moving) = KeyToMove::start().await;
    node.pause_and_begin_copy();

    let first = node.copied_branches(moving.claimant).await;
    node.take_keys_over(moving.claimant).await;
    let second = node.copied_branches(moving.holder).await;

    assert_eq!(
        first,
        HashSet::default(),
        "the key had yet to move when its new partition was copied"
    );
    assert_eq!(
        second,
        HashSet::from_iter([moving.key.clone()]),
        "neither copy of the paused domain holds the key"
    );
    moving.moves_once_the_domain_runs_again(&node).await;
}

/// A processor's timer can still send a record while the domain is paused, and the record has its
/// key taken over. The record gets its branch. The former partition keeps the key for the copy a
/// backup has yet to make of it.
#[nervix_primitives::test]
async fn a_key_that_a_record_demands_during_a_pause_stays_for_the_copy_of_its_former_partition() {
    for inherited in [false, true] {
        let (node, moving) = if inherited {
            KeyToMove::start_inherited().await
        } else {
            KeyToMove::start().await
        };
        node.pause_and_begin_copy();

        let first = node.copied_branches(moving.claimant).await;
        node.place(&moving.key, at(2))
            .await
            .assured("a pause refuses no record that is already in the domain");
        let second = node.copied_branches(moving.holder).await;

        assert_eq!(first, HashSet::default());
        assert_eq!(
            second,
            HashSet::from_iter([moving.key.clone()]),
            "neither copy of the paused domain holds the key, inherited: {inherited}"
        );
        moving.moves_once_the_domain_runs_again(&node).await;
    }
}

/// When the background forget started by a demanded claim finishes as withheld during a backup
/// pause, the takeover pass after the pause still retires that finished attempt and retries the
/// forget so the former partition drops the branch.
#[nervix_primitives::test]
async fn a_forget_withheld_during_a_pause_is_retried_once_the_domain_runs_again() {
    for inherited in [false, true] {
        let (node, moving) = if inherited {
            KeyToMove::start_inherited().await
        } else {
            KeyToMove::start().await
        };
        let claimant = node.service(moving.claimant);
        let mut finished = claimant.forget_finished.subscribe();
        node.pause_and_begin_copy();

        let first = node.copied_branches(moving.claimant).await;
        node.place(&moving.key, at(2))
            .await
            .assured("a pause refuses no record that is already in the domain");
        if !claimant.has_completed_forget() {
            timeout(HANG_GUARD, finished.changed())
                .await
                .assured("the paused forget attempt finishes without hanging")
                .assured("the partition keeps its forget completion channel");
        }
        assert!(
            claimant.has_completed_forget(),
            "the forget attempt ended as withheld during the pause, inherited: {inherited}"
        );
        let second = node.copied_branches(moving.holder).await;

        assert_eq!(first, HashSet::default());
        assert_eq!(
            second,
            HashSet::from_iter([moving.key.clone()]),
            "neither copy of the paused domain holds the key, inherited: {inherited}"
        );
        moving.moves_once_the_domain_runs_again(&node).await;
    }
}

/// An older record can still ask the former partition for a key that the new one took over during
/// the pause. At any other time the former partition gives its branch up for the record. Here the
/// copy of the new partition may have been made before it had the key, so the record waits for the
/// end of the pause.
#[nervix_primitives::test]
async fn an_older_record_takes_no_key_from_the_copy_of_its_former_partition() {
    let (node, moving) = KeyToMove::start_inherited().await;
    let older = moving.named_by_an_older_record();
    node.pause_and_begin_copy();

    let first = node.copied_branches(moving.claimant).await;
    node.place(&moving.key, at(2))
        .await
        .assured("a pause refuses no record that is already in the domain");
    let waits = node.place(&older, at(3)).await;
    let second = node.copied_branches(moving.holder).await;

    assert!(
        waits.is_err(),
        "the former partition gave its branch up: {waits:?}"
    );
    assert_eq!(first, HashSet::default());
    assert_eq!(
        second,
        HashSet::from_iter([moving.key.clone()]),
        "neither copy of the paused domain holds the key"
    );
    node.install_status(DomainStatus::Running);
    node.place(&older, at(4))
        .await
        .assured("the record goes on once the domain runs again");
}

/// The records a domain admitted before a pause go on to their end in it, and one of them may need
/// a key that is still to move. So until this node begins its copy, a key moves as at any other
/// time, and the copy then finds it in its new partition.
#[nervix_primitives::test]
async fn a_pause_without_a_copy_holds_no_key_back() {
    for inherited in [false, true] {
        let (node, moving) = if inherited {
            KeyToMove::start_inherited().await
        } else {
            KeyToMove::start().await
        };
        node.install_status(DomainStatus::Paused);

        node.place(&moving.key, at(2))
            .await
            .assured("a pause refuses no record that is already in the domain");

        node.take_keys_over(moving.claimant).await;
        moving.has_moved(&node).await;
        node.pause_and_begin_copy();
        assert_eq!(
            node.copied_branches(moving.holder).await,
            HashSet::default(),
            "the former partition has forgotten the key, inherited: {inherited}"
        );
        assert_eq!(
            node.copied_branches(moving.claimant).await,
            HashSet::from_iter([moving.key.clone()]),
            "the new partition's copy holds the key, inherited: {inherited}"
        );
    }
}

/// A partition is taking keys over when its node begins its copy. The copy proceeds while the
/// claim is waiting on another partition, which keeps the branch for its own copy.
#[nervix_primitives::test]
async fn a_backup_copies_a_registry_while_a_takeover_waits_for_its_former_partition() {
    let (from, to) = (direct(4), direct(8));
    let (holder, claimant) = (Unit::partition(1), Unit::partition(5));
    let keys = moved_tenants(from, holder, to, claimant)
        .take(3)
        .collect::<HashSet<_>>();
    let epoch = changed_epoch(from, to);
    let node = TestNode::start().await;
    node.apply(&scheduled(&first_epoch(from))).await;
    for key in &keys {
        node.place(key, at(1))
            .await
            .assured("the partition places a key of its own");
    }
    node.apply(&scheduled(&epoch)).await;
    node.activate().await;

    let asked = node.service(holder);
    let busy = asked.owner.lock().await;
    let pause_and_copy = async {
        let_others_wait().await;
        node.pause_and_begin_copy();
        let copied = node.copied_branches(claimant).await;
        drop(busy);
        copied
    };
    let ((), first) = timeout(HANG_GUARD, async {
        tokio::join!(node.take_keys_over(claimant), pause_and_copy)
    })
    .await
    .assured("the copy can finish before the former partition answers");

    assert!(first.is_empty(), "the first copy preceded the takeover");
    assert_eq!(
        node.copied_branches(holder).await,
        keys,
        "the former partition keeps every key during the pause"
    );
    node.install_status(DomainStatus::Running);
    node.take_keys_over(claimant).await;
    assert_eq!(node.pending(&epoch), 0, "no partition holds a key to move");
    assert_eq!(node.copied_branches(holder).await, HashSet::default());
    assert_eq!(node.copied_branches(claimant).await, keys);
}

/// Once a node has begun its copy, its partitions begin no new maintenance takeover.
#[nervix_primitives::test]
async fn no_takeover_begins_while_a_node_copies_the_paused_domain() {
    let (node, moving) = KeyToMove::start().await;
    node.pause_and_begin_copy();
    let current = node.service(moving.claimant);
    let _copying = current.claims.lock().await;

    node.take_keys_over(moving.claimant)
        .now_or_never()
        .assured("a partition that takes nothing over waits for no turn");
}

/// Looking for keys to move must leave the registry available to the backup. A former owner that
/// has not answered a catalog request has not released a key in that request.
#[nervix_primitives::test]
async fn a_capture_finishes_while_a_former_partition_has_not_answered_its_catalog() {
    let runtime = Runtime::default();
    let mut former_owner = SilentOwner::beside(&runtime).await;
    former_owner.lose_graphs();
    former_owner.come_back();
    runtime.sync_domains(&BTreeMap::from([(
        domain("default"),
        unpaced_domain_state("default"),
    )]));
    let node = TestNode { runtime };
    let from = direct(4);
    let to = direct(8);
    let former = Unit::partition(0);
    let claimant = Unit::partition(4);
    let first = with_partition_on(
        scheduled(&first_epoch(from)),
        former,
        former_owner.node.clone(),
    );
    node.apply(&first).await;
    let epoch = changed_epoch(from, to);
    let grown = with_partition_on(scheduled(&epoch), former, former_owner.node.clone());
    node.apply(&grown).await;
    node.activate().await;

    former_owner.silence_claims();
    let before = former_owner.times_asked_about_catalogs();
    let mut takeover = pin!(node.take_keys_over(claimant));
    timeout(HANG_GUARD, async {
        nervix_primitives::select! {
            () = former_owner.until_asked_about_another_catalog(before) => {}
            () = &mut takeover => panic!("the former partition has yet to answer the catalog"),
        }
    })
    .await
    .assured("maintenance asks for the former partition's catalog");

    node.pause_and_begin_copy();
    let copy = async {
        let copied = node.copied_branches(claimant).await;
        former_owner.answer_claims();
        copied
    };
    let ((), copied) = timeout(HANG_GUARD, async { tokio::join!(takeover, copy) })
        .await
        .assured(
            "the backup can copy the registry before the former partition answers the catalog",
        );
    assert!(copied.is_empty(), "the unanswered catalog moved no key");
}

/// A partition has taken over a key when its node begins its copy. Its separate forget worker may
/// finish beside the copy, which must still find the branch on the claimant and nowhere else.
#[nervix_primitives::test]
async fn a_takeover_under_way_ends_with_the_forget_in_hand_when_its_node_begins_its_copy() {
    let (node, moving) = KeyToMove::start().await;
    moving.is_taken_over_but_not_forgotten(&node).await;

    let former = node.service(moving.holder);
    let busy = former.owner.lock().await;
    let pause_and_copy = async {
        let_others_wait().await;
        node.pause_and_begin_copy();
        drop(busy);
    };
    timeout(HANG_GUARD, async {
        tokio::join!(node.take_keys_over(moving.claimant), pause_and_copy)
    })
    .await
    .assured("neither partition waits for the other");

    assert!(
        !node.holds(moving.holder, &moving.key).await,
        "the former partition was asked before the copy, so it forgets the key"
    );
    assert_eq!(
        node.copied_branches(moving.claimant).await,
        HashSet::from_iter([moving.key.clone()]),
        "the copy keeps the branch on its claimant"
    );
}

/// A partition that restarts right after it took a key over does not know that the former partition
/// still has to forget it. Only that partition's catalog says so. The node can begin its copy at any
/// step of the takeover that finds this out. Whether the former partition was asked before the copy
/// or not, it forgets the key in the end.
#[nervix_primitives::test]
async fn a_forget_that_only_a_catalog_names_is_asked_for_again_after_a_pause() {
    /// A takeover locks its own partition fewer times than this. Each lock begins a step.
    const STEPS: usize = 8;

    let mut kept = 0;
    for step in 0..STEPS {
        let (node, moving) = KeyToMove::start().await;
        moving.is_taken_over_but_not_forgotten(&node).await;
        node.owner(moving.claimant, |owner| {
            assert!(
                owner.table.owed_forget(&moving.key).is_some(),
                "the new partition took the key over"
            );
            owner.table.owe_forget(&moving.key, None);
        })
        .await;

        // The partition's lock goes back and forth: the takeover waits for it at the start of each
        // step, and gets it once the test has queued for it again.
        let current = node.service(moving.claimant);
        let first = current.owner.lock().await;
        let pause_and_copy = async {
            let mut between_steps = first;
            for _ in 0..step {
                let mut after_the_next = pin!(current.owner.lock());
                assert!(
                    futures_util::poll!(after_the_next.as_mut()).is_pending(),
                    "the test holds the lock"
                );
                drop(between_steps);
                between_steps = after_the_next.await;
            }
            node.pause_and_begin_copy();
        };
        timeout(HANG_GUARD, async {
            tokio::join!(node.take_keys_over(moving.claimant), pause_and_copy)
        })
        .await
        .assured("a takeover needs nothing but its turns with the lock");

        if node.holds(moving.holder, &moving.key).await {
            kept += 1;
        }
        moving.moves_once_the_domain_runs_again(&node).await;
    }
    assert!(
        (1..STEPS).contains(&kept),
        "the copy began before the forget in some runs and after it in others, not {kept} times \
         of {STEPS}"
    );
}

/// A scan that falls between a node's copy and the end of the pause leaves every key where it is.
/// The partition takes them over as soon as the domain runs again, without waiting for its next
/// scan.
#[nervix_primitives::test(start_paused = true)]
async fn a_change_goes_on_as_soon_as_the_domain_runs_again() {
    let (node, moving) = KeyToMove::start_with_maintenance().await;
    sleep(SCAN_INTERVAL / 3).await;
    node.pause_and_begin_copy();
    sleep(SCAN_INTERVAL).await;
    assert!(
        node.holds(moving.holder, &moving.key).await,
        "a scan during the pause has the key's former partition forget it"
    );
    assert!(
        !node.holds(moving.claimant, &moving.key).await,
        "a scan during the pause takes a key over that no record waits for"
    );

    node.install_status(DomainStatus::Running);
    sleep(Duration::from_secs(1)).await;

    moving.has_moved(&node).await;
}

/// The end of a pause wakes a partition between two of its scans. Its next scan still comes when it
/// was due, so an idle branch leaves no later than without the pause.
#[nervix_primitives::test(start_paused = true)]
async fn the_end_of_a_pause_never_puts_off_the_next_scan_of_a_partition() {
    let (node, moving) = KeyToMove::start_with_maintenance().await;
    sleep(SCAN_INTERVAL / 3).await;
    node.pause_and_begin_copy();
    sleep(SCAN_INTERVAL).await;
    // A scan ends at the first branch in use. So the idle one has to be there before the key that
    // arrives once the pause ends.
    let idle = moved_tenants(direct(4), moving.holder, direct(8), moving.claimant)
        .find(|key| *key != moving.key)
        .assured("many tenants of ten thousand move between the two partitions");
    node.begin_branch(moving.claimant, &idle, at(1)).await;
    node.install_status(DomainStatus::Running);

    // The second scan is due two intervals after the change was applied, which is twenty seconds
    // after the pause ended. Three quarters of that have passed after this wait.
    sleep(SCAN_INTERVAL / 2).await;
    assert!(
        node.holds(moving.claimant, &idle).await,
        "nothing but a scan ends an idle branch"
    );
    sleep(SCAN_INTERVAL / 4).await;

    assert!(
        !node.holds(moving.claimant, &idle).await,
        "the scan came later than it was due"
    );
}

/// A result that falls due in a resting unit stays in the state of its branch, for whoever goes on
/// from that state. So while the units rest, a partition removes neither an idle branch nor one over
/// its limit. Its scan waits for the units to run on and then comes with the next look, whether the
/// pause has ended by then or not.
#[nervix_primitives::test(start_paused = true)]
async fn a_partition_removes_no_branch_while_the_units_of_its_domain_rest() {
    for end in [RestEnd::DrainGoesBack, RestEnd::PauseEnds] {
        nervix_primitives::task::consume_budget().await;
        let node = TestNode::start().await;
        node.apply_and_maintain(&scheduled(&first_epoch(direct(1))))
            .await;
        let (idle, over_the_limit, kept) = (tenant("acme"), tenant("globex"), tenant("initech"));
        let now = node.now();
        let earlier = now
            .checked_sub(Duration::from_secs(1))
            .assured("the clock is past the first second it can say");
        for (key, accepted_at) in [(&idle, at(1)), (&over_the_limit, earlier), (&kept, now)] {
            nervix_primitives::task::consume_budget().await;
            node.begin_branch(Unit::SINGLE, key, accepted_at).await;
        }
        node.owner(Unit::SINGLE, |owner| owner.limit = Some(nonzero!(1usize)))
            .await;
        node.install_status(DomainStatus::Paused);
        node.begin_drain_step(PausedDrainStep::Rest);

        // Between two looks of the partition, so none falls on the end of a wait.
        sleep(SCAN_INTERVAL / 3).await;
        sleep(SCAN_INTERVAL).await;
        for key in [&idle, &over_the_limit, &kept] {
            nervix_primitives::task::consume_budget().await;
            assert!(
                node.holds(Unit::SINGLE, key).await,
                "a scan removed a branch while the units rested, {end:?}"
            );
        }

        match end {
            RestEnd::DrainGoesBack => node.begin_drain_step(PausedDrainStep::Release),
            RestEnd::PauseEnds => node.install_status(DomainStatus::Running),
        }
        sleep(SCAN_INTERVAL).await;
        for (key, stays) in [(&idle, false), (&over_the_limit, false), (&kept, true)] {
            nervix_primitives::task::consume_budget().await;
            assert_eq!(
                node.holds(Unit::SINGLE, key).await,
                stays,
                "the scan that was due comes once the units run on, {end:?}"
            );
        }
    }
}
