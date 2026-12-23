//! What a save of a unit's lifecycle leaves behind on a node that keeps another one already.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of a save and of an offer that find the lifecycle of a later owner in
//!   the node's store or in its memory, of a save that finds a later one of its own run, and of the
//!   announcement that wakes what waits for a lifecycle on this node.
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
    branch_lifecycle_state::BranchLifecycleCheckpoint,
    test_fixtures::{
        branch_lifecycle_snapshot, domain, install_unpaced_test_domain, named,
        publish_state_identity, string_branch_key,
    },
};

/// The owner history the run of these tests forms its lifecycles in.
const OWN_HISTORY: CheckpointLineage = CheckpointLineage::new(10);

/// The history of the owner that replaced it.
const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(11);

/// This node's run of a deduplicator, which forms its lifecycles in [`OWN_HISTORY`].
struct SavingRun {
    runtime: Runtime,
    placement: RuntimeStatePlacement,
    _directory: tempfile::TempDir,
}

impl SavingRun {
    fn new() -> Self {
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
        let processor = named::<ModelName>("seen_orders");
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::Deduplicator,
            processor.clone(),
        );
        let placement = runtime
            .run_state_placement_for_unit(
                &domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Deduplicator,
                processor,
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

    /// Whether `act` announced a lifecycle to what waits for one on this node, as a restore does.
    fn announces(&self, act: impl FnOnce(&Self)) -> bool {
        let installs = self.runtime.branch_lifecycle_installs();
        act(self);
        installs
            .has_changed()
            .expect("the runtime that announces lives as long as the run")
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
