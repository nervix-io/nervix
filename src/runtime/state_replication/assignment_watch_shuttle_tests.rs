//! A replica task's wait for its node's next schedule, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a schedule installed at any moment around a replica's round is
//!   never missed by a branch that waits for it.
//! - **Depends on.** The production wait, the production record of a replica's branch checkpoints
//!   and the Shuttle runner of the model harness.
//! - **Must not know.** How a round reaches its owner, or how a schedule is committed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_interconnect::{BranchCheckpointCursor, RuntimeState};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    CheckpointLineage, CheckpointRevision, SchemaFingerprint, WasmStateGeneration,
    WasmStateGenerations,
};
use nervix_primitives::{publication::ArcSwapOption, sync::Arc};

use super::*;
use crate::runtime::{
    BranchKey, ScheduledStateIdentity,
    branch_checkpoint_catalog::{CatalogedCheckpoint, CheckpointListing, CheckpointPage},
    branch_lifecycle_state::NamedBranches,
    state_replication::replica_branch_checkpoints::{Held, ReplicaBranchCheckpoints, StepOutcome},
    test_fixtures::string_branch_key,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

fn schema() -> SchemaFingerprint {
    SchemaFingerprint::from_digest([7; 32])
}

/// The assignment of a schedule that names `generations` of a processor's guest state.
fn naming(generations: WasmStateGenerations) -> StdArc<ScheduledStateAssignment> {
    StdArc::new(ScheduledStateAssignment {
        checkpoint_lineage: CheckpointLineage::new(0),
        identity: ScheduledStateIdentity {
            schema_fingerprint: schema(),
            inferencer_model: None,
            wasm_state_generations: Some(generations),
        },
        checkpoint_owners: None,
    })
}

/// The owner's catalog once it started the state of `generation` for the one branch `branch`.
fn listing(branch: Option<BranchKey>, generation: WasmStateGeneration) -> CheckpointListing {
    CheckpointListing::Restarted(CheckpointPage {
        cursor: BranchCheckpointCursor {
            epoch: 1,
            sequence: 1,
        },
        removed: Vec::new(),
        revised: vec![CatalogedCheckpoint {
            branch,
            state: RuntimeState::WasmProcessor {
                schema: schema(),
                generation,
            },
            lineage: CheckpointLineage::new(0),
            lsm: 1,
            awaited: false,
        }],
        more: false,
    })
}

/// A node installs the schedule of a reset while its replica task runs the round that reads of the
/// reset's new state, about which the owner has nothing more to offer. Whether the installation
/// lands before the task looks, between the look and the branch's step, between the step and the
/// wait, or during the wait, the task then fetches the state. A task that looked only after its
/// round, or that forgot the branch, would wait for ever, which Shuttle reports as a deadlock.
fn a_schedule_racing_the_round_that_reads_of_its_state() {
    shuttle::future::block_on(async {
        let branch = string_branch_key("tenant", "acme");
        let mut generations = WasmStateGenerations::first();
        let installed: SharedStateAssignment = Arc::new(ArcSwapOption::empty());
        installed.store(Some(naming(generations.clone())));
        let (publications, announced) = watch::channel(0_u64);
        let mut schedule = AssignmentWatch::new(installed.clone(), announced);
        let started = generations.begin_every_branch();
        let installation = nervix_primitives::task::spawn({
            let installed = installed.clone();
            async move {
                installed.store(Some(naming(generations)));
                publications.send_replace(1);
                // A node keeps publishing assignments for as long as its replica tasks run.
                publications
            }
        });

        let named = NamedBranches::from_keys([branch.clone()]);
        let mut checkpoints = ReplicaBranchCheckpoints::default();
        let mut fetched = Vec::new();
        schedule.look();
        checkpoints.apply(listing(branch, started));
        loop {
            for step in checkpoints.plan(&named) {
                let assignment = installed
                    .load_full()
                    .expect("the node published an assignment before the task started");
                let fingerprint = step.branch.as_ref().map(|branch| branch.fingerprint());
                let mut outcome = StepOutcome::Unscheduled;
                if assignment.identity.names(step.state, fingerprint.as_ref()) {
                    fetched.push(step.target);
                    outcome = StepOutcome::Settled(Held::Revision(step.target));
                }
                checkpoints.settle(step, outcome);
            }
            if !checkpoints.awaits_schedule() {
                break;
            }
            schedule.replaced().await;
            schedule.look();
        }

        assert_eq!(
            fetched,
            [CheckpointRevision::new(CheckpointLineage::new(0), 1)]
        );
        drop(installation.await.assured(MODEL_TASK_JOINS));
    });
}

#[test]
fn shuttle_a_schedule_racing_a_replicas_round_is_never_missed() {
    check_interleavings(a_schedule_racing_the_round_that_reads_of_its_state);
}
