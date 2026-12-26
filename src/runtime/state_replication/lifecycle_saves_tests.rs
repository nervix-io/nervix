//! What a save of a unit's lifecycle leaves behind on a node that keeps another one already.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of a save and of an offer that find the lifecycle of a later owner in
//!   the node's store or in its memory, of a save that finds a later one of its own run, of what the
//!   store keeps where the run's owner history went on during a save, of the announcement that wakes
//!   what waits for a lifecycle on this node, and of what a sync takes for saved: a lifecycle the
//!   run tells its replicas of, in the history the run has reached.
//! - **Depends on.** The production save, a state store in a temporary directory and a published
//!   state identity.
//! - **Must not know.** When a unit saves its lifecycle, branch tasks or schedules.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_execution::Executor;
use nervix_models::{CheckpointLineage, ModelKind, ModelName, Unit};
use nervix_primitives::sync::StdArc;

use super::*;
use crate::runtime::{
    RuntimeEnvironment, RuntimeSettings, RuntimeStateKind,
    branch_lifecycle_state::{BranchLifecycleCheckpoint, LifecycleReach},
    state_replication::unit_lineages::UnitRun,
    test_fixtures::{
        branch_lifecycle_snapshot, domain, install_unpaced_test_domain, named,
        publish_state_identity, string_branch_key,
    },
};

/// The owner history the run of these tests forms its lifecycles in.
const OWN_HISTORY: CheckpointLineage = CheckpointLineage::new(10);

/// The history of the owner that replaced it.
const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(11);

/// This node's run of a graph node, which forms its lifecycles in [`OWN_HISTORY`].
struct SavingRun {
    runtime: Runtime,
    placement: RuntimeStatePlacement,
    _directory: tempfile::TempDir,
}

impl SavingRun {
    /// The run of a deduplicator.
    fn new() -> Self {
        Self::of(ModelKind::Deduplicator, "seen_orders")
    }

    /// The run of the graph node `name` of kind `kind`.
    fn of(kind: ModelKind, name: &str) -> Self {
        let directory = tempfile::tempdir().expect("the state directory opens");
        let database = fjall::Database::builder(directory.path())
            .open()
            .expect("the state database opens");
        let environment = RuntimeEnvironment {
            db: Some(database),
            ..RuntimeEnvironment::transient(Executor::default())
        };
        let settings = RuntimeSettings::resolve(Some(Duration::from_secs(60)), None)
            .expect("the runtime settings declare no validation");
        let runtime = Runtime::with_environment(environment, settings)
            .expect("the runtime opens its state store");
        let domain = domain("saved");
        install_unpaced_test_domain(&runtime, &domain);
        let node = named::<ModelName>(name);
        publish_state_identity(&runtime, &domain, kind, node.clone());
        let placement = runtime
            .run_state_placement_for_unit(
                &domain,
                RuntimeStateKind::BranchLru,
                kind,
                node,
                Unit::SINGLE,
                None,
            )
            .expect("the run's lifecycle is placed");
        placement.checkpoint_lineage.store(OWN_HISTORY);
        Self {
            runtime,
            placement,
            _directory: directory,
        }
    }

    fn save(
        &self,
        lifecycle: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<(), BranchLruSnapshotError> {
        self.runtime
            .persist_branch_lru_snapshot(self.placement.clone(), lifecycle)
    }

    /// Leaves `lifecycle` in the node's store.
    fn store(&self, lifecycle: &PersistedRuntimeStateEntry) {
        let written = self
            .runtime
            .inner
            .state_store
            .as_ref()
            .expect("the runtime has a state store")
            .persist_captured_snapshot(&self.placement, lifecycle)
            .expect("the state store takes the lifecycle");
        assert!(written, "the store kept nothing before it");
    }

    /// Leaves `lifecycle` in the node's memory, as a replica holds what its owner sent.
    fn hold(&self, lifecycle: &PersistedRuntimeStateEntry) {
        self.runtime
            .replicated_branch_lifecycle(&self.placement)
            .install(StdArc::new(BranchLifecycleCheckpoint::new(
                lifecycle.clone(),
            )));
    }

    fn stored(&self) -> Option<PersistedRuntimeStateEntry> {
        self.runtime
            .stored_runtime_state_snapshot(&self.placement)
            .expect("the state store reads the lifecycle")
    }

    fn held(&self) -> Option<PersistedRuntimeStateEntry> {
        let held = self.runtime.branch_lifecycle(&self.placement)?.latest()?;
        Some(held.snapshot().clone())
    }

    /// Ends a save of `saved`, which the store has `written` or refused.
    fn settle(
        &self,
        saved: &PersistedRuntimeStateEntry,
        written: bool,
    ) -> error_stack::Result<(), BranchLruSnapshotError> {
        let store = self
            .runtime
            .inner
            .state_store
            .as_deref()
            .expect("the runtime has a state store");
        settle_stored_lifecycle(
            store,
            &self.placement,
            &self.runtime.replicated_branch_lifecycle(&self.placement),
            saved.revision(),
            written,
        )
    }

    /// Whether `act` announced a lifecycle to what waits for one on this node, as a restore does.
    fn announces(&self, act: impl FnOnce(&Self)) -> bool {
        let installs = self.runtime.branch_lifecycle_installs();
        act(self);
        installs
            .has_changed()
            .expect("the runtime that announces lives as long as the run")
    }

    /// Whether the run published lifecycle `number` or a later one of its own.
    fn publishes(&self, number: u64) -> bool {
        self.runtime.publishes_branch_list(&self.placement, number)
    }

    /// Makes the node learn that the unit's owner goes on in `history`, and what that makes of this
    /// run.
    fn follow(&self, history: CheckpointLineage, run: UnitRun) {
        self.runtime
            .inner
            .checkpoint_lineages
            .get_mut(&self.placement.unit_ref())
            .expect("the node keeps the unit's histories")
            .follow(history, run);
    }

    /// Whether the run saves its state in `history`.
    fn runs_in(&self, history: CheckpointLineage) -> bool {
        self.runtime
            .runs_in_history(&self.placement.unit_ref(), history)
    }
}

/// Lifecycle `number` of `history`, which names the branch of each of `tenants`.
fn lifecycle(
    history: CheckpointLineage,
    number: u64,
    tenants: &[&str],
) -> PersistedRuntimeStateEntry {
    let branches = tenants
        .iter()
        .map(|tenant| string_branch_key("tenant", tenant))
        .collect::<Vec<_>>();
    PersistedRuntimeStateEntry {
        lineage: history,
        ..branch_lifecycle_snapshot(number, &branches)
    }
}

fn assert_superseded(saved: error_stack::Result<(), BranchLruSnapshotError>, number: u64) {
    let error = saved.expect_err("a lifecycle the node did not keep is not saved");
    assert!(
        matches!(
            error.current_context(),
            BranchLruSnapshotError::Superseded { lsm } if *lsm == number
        ),
        "the save names the lifecycle the node did not keep, found {error:?}"
    );
}

/// The store keeps the lifecycle of the owner that replaced this run, whatever the numbers are. A
/// save that counted as stored then would let the run's claims be settled by a lifecycle that never
/// heard of them, so it fails, and the node holds and offers nothing of it.
#[nervix_primitives::test]
async fn a_save_fails_when_the_store_keeps_a_later_owners_lifecycle() {
    let run = SavingRun::new();
    let new_owners = lifecycle(LATER_HISTORY, 3, &["alpha", "beta"]);
    run.store(&new_owners);

    let saved = run.save(lifecycle(OWN_HISTORY, 41, &["alpha", "gamma"]));

    assert_superseded(saved, 41);
    assert_eq!(run.stored(), Some(new_owners));
    assert_eq!(run.held(), None);
}

/// The lifecycle this node holds is what it confirms to the owner it keeps a copy for. A run that
/// ends after that copy arrived leaves it in place.
#[nervix_primitives::test]
async fn a_save_fails_when_the_node_holds_a_later_owners_lifecycle() {
    let run = SavingRun::new();
    let new_owners = lifecycle(LATER_HISTORY, 3, &["alpha", "beta"]);
    run.hold(&new_owners);

    let saved = run.save(lifecycle(OWN_HISTORY, 41, &["alpha", "gamma"]));

    assert_superseded(saved, 41);
    assert_eq!(run.held(), Some(new_owners));
}

/// An offer stores nothing, and replaces a later owner's lifecycle as little as a save does.
#[nervix_primitives::test]
async fn an_offer_leaves_a_later_owners_lifecycle_in_place() {
    let run = SavingRun::new();
    let new_owners = lifecycle(LATER_HISTORY, 3, &["alpha", "beta"]);
    run.hold(&new_owners);

    run.runtime.publish_branch_lru_snapshot(
        run.placement.clone(),
        lifecycle(OWN_HISTORY, 41, &["alpha", "gamma"]),
    );

    assert_eq!(run.held(), Some(new_owners));
}

/// A checkpoint of the same run can store a later lifecycle first. That one names everything this
/// one does, so the save has nothing left to do and succeeds.
#[nervix_primitives::test]
async fn a_save_succeeds_when_the_store_keeps_a_later_lifecycle_of_the_same_run() {
    let run = SavingRun::new();
    let later = lifecycle(OWN_HISTORY, 9, &["alpha", "beta"]);
    run.store(&later);

    run.save(lifecycle(OWN_HISTORY, 7, &["alpha"]))
        .expect("a later lifecycle of the run is stored");

    assert_eq!(run.stored(), Some(later));
}

/// The node installs a later history of the same owner while the run's lifecycle is being written.
/// An answer to a replica has read the lifecycle held before, by then in the later history, and
/// stores it there after the run's own was stored in the earlier one. It would be the one a crash
/// brings back, with a branch that the run had already said it forgot. So the save has ended only
/// once the store keeps the run's own in the later history.
#[nervix_primitives::test]
async fn a_lifecycle_saved_as_its_owners_history_went_on_ends_up_stored_in_the_later_one() {
    let run = SavingRun::new();
    let saved = lifecycle(OWN_HISTORY, 7, &["alpha"]);
    run.store(&saved);
    run.store(&lifecycle(LATER_HISTORY, 6, &["alpha", "forgotten"]));
    run.placement.checkpoint_lineage.store(LATER_HISTORY);
    let continued = lifecycle(LATER_HISTORY, 7, &["alpha"]);
    run.hold(&continued);

    run.settle(&saved, true)
        .expect("the store takes the lifecycle in the later history");

    assert_eq!(run.stored(), Some(continued));
}

/// A save beside the run's loop can end after the loop stored a later lifecycle, which the store
/// kept in its place. When the run's history goes on just then, the later lifecycle is what goes on
/// into it in the store, as it does in the node's memory, and never the earlier one.
#[nervix_primitives::test]
async fn a_save_that_ends_late_takes_the_newest_lifecycle_into_a_later_owner_history() {
    let run = SavingRun::new();
    run.store(&lifecycle(OWN_HISTORY, 9, &["alpha", "beta"]));
    run.placement.checkpoint_lineage.store(LATER_HISTORY);
    let continued = lifecycle(LATER_HISTORY, 9, &["alpha", "beta"]);
    run.hold(&continued);

    run.settle(&lifecycle(OWN_HISTORY, 7, &["alpha"]), false)
        .expect("a later lifecycle of the run is stored");

    assert_eq!(run.stored(), Some(continued));
}

/// The node has lost the unit to another owner, whose lifecycle it holds by now, as the run learns
/// that its own history went on. The run's save fails and leaves the store as it is: what the node
/// holds is not the run's.
#[nervix_primitives::test]
async fn a_save_whose_node_holds_another_owners_lifecycle_takes_none_into_a_later_history() {
    let run = SavingRun::new();
    let saved = lifecycle(OWN_HISTORY, 7, &["alpha"]);
    run.store(&saved);
    run.placement.checkpoint_lineage.store(LATER_HISTORY);
    run.hold(&lifecycle(
        CheckpointLineage::new(12),
        3,
        &["alpha", "beta"],
    ));

    assert_superseded(run.settle(&saved, true), 7);

    assert_eq!(run.stored(), Some(saved));
}

/// A run that begins again in the same history can number its lifecycles below those of an attempt
/// that was given up. What the node holds is the run's, and not the higher number left behind.
#[nervix_primitives::test]
async fn a_run_that_begins_again_holds_what_it_saves_in_place_of_a_higher_number() {
    let run = SavingRun::new();
    run.hold(&lifecycle(OWN_HISTORY, 12, &["alpha", "given_up"]));

    let saved = lifecycle(OWN_HISTORY, 7, &["alpha", "beta"]);
    run.save(saved.clone())
        .expect("the run saves its lifecycle in its own history");

    assert_eq!(run.stored(), Some(saved.clone()));
    assert_eq!(run.held(), Some(saved));
}

/// The routes of an entry point keep one lifecycle between them and save it apart, so a route can
/// come with an older one after another route saved a newer. The save succeeds, and the replicas go
/// on copying the newer lifecycle, which names every branch of the older one.
#[nervix_primitives::test]
async fn an_older_save_of_an_entry_point_leaves_the_newer_one_in_place() {
    for kind in [ModelKind::Ingestor, ModelKind::Reingestor] {
        let run = SavingRun::of(kind, "orders_in");
        let newer = lifecycle(OWN_HISTORY, 9, &["alpha", "beta"]);
        run.save(newer.clone())
            .expect("one route saves the lifecycle");

        run.save(lifecycle(OWN_HISTORY, 7, &["alpha"]))
            .expect("a newer lifecycle of the run is saved already");

        assert_eq!(run.stored(), Some(newer.clone()), "stored of {kind:?}");
        assert_eq!(run.held(), Some(newer), "held of {kind:?}");
    }
}

/// Another route's newer lifecycle counts as saved, and a later owner's does not. An owner that
/// took over can number its lifecycles above those of the entry point's run, and names none of the
/// branches that began here since.
#[nervix_primitives::test]
async fn an_entry_points_save_fails_when_the_node_holds_a_later_owners_lifecycle() {
    let run = SavingRun::of(ModelKind::Ingestor, "orders_in");
    let new_owners = lifecycle(LATER_HISTORY, 52, &["alpha", "beta"]);
    run.hold(&new_owners);

    let saved = run.save(lifecycle(OWN_HISTORY, 41, &["alpha", "gamma"]));

    assert_superseded(saved, 41);
    assert_eq!(run.held(), Some(new_owners));
}

/// A sync answers for a unit's list once the run published it. A node that keeps a later owner's
/// list published nothing of its own, whatever the number. A list the run published answers for
/// itself and every earlier one, and for no later one.
#[nervix_primitives::test]
async fn a_run_publishes_what_it_saved_and_not_what_the_node_holds_for_a_later_owner() {
    let replaced = SavingRun::new();
    assert!(!replaced.publishes(1), "the node holds no lifecycle yet");
    replaced.hold(&lifecycle(LATER_HISTORY, 9, &["alpha", "beta"]));
    assert!(!replaced.publishes(7), "what it holds is a later owner's");

    let run = SavingRun::new();
    run.save(lifecycle(OWN_HISTORY, 7, &["alpha"]))
        .expect("the run saves its lifecycle");
    assert!(run.publishes(6), "a later lifecycle answers for this one");
    assert!(run.publishes(7));
    assert!(!run.publishes(8), "the run published no such lifecycle yet");
}

/// A unit that forgot a key saves the list without it for its own node first, and tells its replicas
/// with its next regular save. A sync answers for what the replicas can take, so it goes by the list
/// they were told of last.
#[nervix_primitives::test]
async fn a_list_saved_for_this_node_alone_is_not_published_before_the_next_regular_save() {
    let run = SavingRun::new();
    run.save(lifecycle(OWN_HISTORY, 7, &["alpha", "forgotten"]))
        .expect("the run saves its lifecycle");
    let without_forgotten = lifecycle(OWN_HISTORY, 8, &["alpha"]);

    run.runtime
        .replicated_branch_lifecycle(&run.placement)
        .install_own(
            &StdArc::new(BranchLifecycleCheckpoint::new(without_forgotten.clone())),
            &run.placement.checkpoint_lineage,
            LifecycleReach::Node,
        );
    assert_eq!(run.held(), Some(without_forgotten.clone()));
    assert!(run.publishes(7));
    assert!(!run.publishes(8), "the replicas were not told of it yet");

    run.save(without_forgotten)
        .expect("the unit's regular save stores its lifecycle");
    assert!(run.publishes(8));
}

/// A sync asks for what a unit saves in the history its owner was committed in. The run of an owner
/// that another node replaced never gets there, and the run of an owner that stays does once the
/// node has taken it along. A node that was told no history of the unit has nothing to tell apart.
#[nervix_primitives::test]
async fn a_run_saves_in_its_own_history_until_the_node_takes_it_into_a_later_one() {
    let run = SavingRun::new();
    assert!(run.runs_in(OWN_HISTORY) && run.runs_in(LATER_HISTORY));

    run.runtime
        .inner
        .checkpoint_lineages
        .insert(run.placement.unit_ref(), OWN_HISTORY.into());
    assert!(run.runs_in(OWN_HISTORY) && !run.runs_in(LATER_HISTORY));

    run.follow(LATER_HISTORY, UnitRun::Elsewhere);
    assert!(run.runs_in(OWN_HISTORY) && !run.runs_in(LATER_HISTORY));

    run.follow(LATER_HISTORY, UnitRun::Continues);
    assert!(!run.runs_in(OWN_HISTORY) && run.runs_in(LATER_HISTORY));
}

/// A restore waits for the lifecycle of the branches it took over. A run brings one to this node by
/// saving or offering it, and either wakes the restore. A lifecycle the node didn't take, because it
/// keeps a later owner's, wakes nobody: there is nothing new to read.
#[nervix_primitives::test]
async fn only_a_lifecycle_the_node_takes_is_announced_to_what_waits_for_one() {
    let run = SavingRun::new();

    assert!(
        run.announces(|run| {
            run.save(lifecycle(OWN_HISTORY, 7, &["alpha"]))
                .expect("the run saves its lifecycle");
        }),
        "a saved lifecycle is announced"
    );
    assert!(
        run.announces(|run| {
            run.runtime.publish_branch_lru_snapshot(
                run.placement.clone(),
                lifecycle(OWN_HISTORY, 8, &["alpha", "beta"]),
            );
        }),
        "an offered lifecycle is announced"
    );

    run.hold(&lifecycle(LATER_HISTORY, 3, &["alpha", "beta"]));

    assert!(
        !run.announces(|run| {
            run.runtime.publish_branch_lru_snapshot(
                run.placement.clone(),
                lifecycle(OWN_HISTORY, 9, &["alpha", "gamma"]),
            );
        }),
        "an offer the node did not take announces nothing"
    );
    assert!(
        !run.announces(|run| {
            assert_superseded(
                run.save(lifecycle(OWN_HISTORY, 10, &["alpha", "gamma"])),
                10,
            );
        }),
        "a save the node did not take announces nothing"
    );
}
