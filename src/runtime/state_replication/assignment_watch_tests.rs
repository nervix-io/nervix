//! Layer: test harness.
//! Owns: which published assignments end a replica task's wait for this node's next schedule.
//! May depend on: the wait, and assignments a test publishes in the order a node does.
//! Must not know: the runtime that installs schedules, or what the task does in between.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;
use nervix_models::{CheckpointLineage, SchemaFingerprint};
use nervix_primitives::{publication::ArcSwapOption, sync::Arc};

use super::*;
use crate::runtime::ScheduledStateIdentity;

/// The published assignment of one unit, and the watch of the unit's replica task.
struct WatchedUnit {
    assignment: SharedStateAssignment,
    publications: watch::Sender<u64>,
    watch: AssignmentWatch,
}

impl WatchedUnit {
    /// A unit whose task saw the assignment published for it.
    fn seen() -> Self {
        let assignment = Arc::new(ArcSwapOption::empty());
        let (publications, announced) = watch::channel(0);
        let mut unit = Self {
            watch: AssignmentWatch::new(assignment.clone(), announced),
            assignment,
            publications,
        };
        unit.publish();
        unit.watch.look();
        unit
    }

    /// Publish the unit's assignment of another schedule, which says what the one before said.
    fn publish(&self) {
        self.assignment
            .store(Some(StdArc::new(ScheduledStateAssignment {
                checkpoint_lineage: CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    inferencer_model: None,
                    wasm_state_generations: None,
                },
                checkpoint_owners: None,
            })));
        self.announce();
    }

    /// Announce an assignment, as a node does after it published the one of any of its units.
    fn announce(&self) {
        self.publications.send_modify(|published| {
            *published = published
                .checked_add(1)
                .expect("a test publishes far fewer than 2^64 assignments");
        });
    }

    /// Whether the wait for another assignment ends at once.
    fn is_replaced(&mut self) -> bool {
        self.watch.replaced().now_or_never().is_some()
    }
}

#[nervix_primitives::test]
async fn only_an_assignment_of_the_unit_itself_ends_the_wait() {
    let mut unit = WatchedUnit::seen();
    assert!(!unit.is_replaced());

    unit.announce();
    assert!(
        !unit.is_replaced(),
        "another unit's assignment says nothing about this one"
    );

    unit.publish();
    assert!(unit.is_replaced());
}

/// A replica task gives a wait up when its owner's offer comes first. The assignment published
/// meanwhile still ends the next wait, until the task looks at it.
#[nervix_primitives::test]
async fn an_assignment_is_kept_for_the_next_wait_until_the_task_sees_it() {
    let mut unit = WatchedUnit::seen();
    unit.publish();
    assert!(unit.is_replaced());
    assert!(unit.is_replaced());

    unit.watch.look();
    assert!(!unit.is_replaced());
}
