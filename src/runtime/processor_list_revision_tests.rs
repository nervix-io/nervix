//! Which revision a processor unit gives the list of its branches.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that a unit's list gets a revision of its own whenever it says something else,
//!   also when no branch comes, goes or is active: as the unit starts in another change of the
//!   partition count than its stored list names, as the change it takes part in ends, and as its
//!   branches go to its next task. And that a list which says the same keeps its revision.
//! - **Depends on.** The partitioned window unit of the claim settlement tests, and the list a
//!   running unit checkpoints.
//! - **Must not know.** How a replica or a recovery compares two copies of a list.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

impl RepartitionedUnit {
    /// Starts the unit on the list its node stored, in the change of the count its template takes
    /// part in, or outside any.
    async fn restart(&self, input: &RelayBroadcast<RelayRecordBatch>) -> RunningProcessor {
        if self.fixture.template.partition_transition.is_some() {
            return self.start(input).await;
        }
        self.fixture
            .start(&self.runtime, &self.domain, input, Vec::new())
    }
}

impl RunningProcessor {
    /// Ends the unit's part in the change of the count, as a schedule does that retires it.
    async fn retire_change(&self) {
        self.commands
            .send(ProcessorNodeCommand::PartitionTransitionRetired)
            .await
            .expect("the processor takes its retirement");
    }

    /// The list the unit checkpoints now.
    async fn present_list(&self) -> PersistedRuntimeStateEntry {
        self.checkpoint()
            .await
            .expect("the processor checkpoints its branches")
    }
}

/// A unit's list names the change of the count that the unit took part in as it stored the list. So
/// a unit that starts from a list of another time says something else from then on, although it goes
/// on with the same branch. The list then gets the next revision, because a replica takes no second
/// copy of a revision it has. A unit that goes on where it was keeps its list as it is.
#[nervix_primitives::test]
async fn a_unit_gives_the_list_of_another_change_its_next_revision() {
    // The branch stays in the unit whatever the count.
    let gamma = tenant("gamma");
    let earlier = PartitionEpochNumber::FIRST;
    for changing in [true, false] {
        for stored_during in [None, Some(earlier), Some(earlier.next())] {
            let mut unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
            let mut present = Some(unit.transition.epoch);
            if !changing {
                unit.end_transition();
                present = None;
            }
            unit.store_crashed_unit_during(stored_during, &[&gamma])
                .await;
            let stored = unit.stored_list();

            let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
            let processor = unit.restart(&input).await;
            let list = processor.restored_lifecycle().await;
            let case = format!("stored during {stored_during:?}, started during {present:?}");
            if stored_during == present {
                assert_eq!(list, stored, "{case}");
            } else {
                assert!(list.lsm > stored.lsm, "{case}: {} is no later", list.lsm);
            }
            let list = StoredLifecycle::decode(&list.payload).expect("the unit's list decodes");
            assert_eq!(list.transition, present, "{case}");
            assert_eq!(list.branches.len(), 1, "{case}");
            processor.stop().await;
        }
    }
}

/// A change of the count can end while no record reaches the unit. Its list names no change from
/// then on, and gets a revision of its own for that. A schedule that ends the change once more
/// changes nothing.
#[nervix_primitives::test]
async fn a_quiet_units_list_gets_a_new_revision_as_its_change_ends() {
    let unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    unit.store_crashed_unit(&tenant("gamma")).await;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = unit.start(&input).await;
    let during = processor.present_list().await;

    processor.retire_change().await;
    let after = processor.present_list().await;
    assert_ne!(after.payload, during.payload, "the list names no change");
    assert!(after.lsm > during.lsm, "{} after {}", after.lsm, during.lsm);

    processor.retire_change().await;
    assert_eq!(processor.present_list().await, after);
    processor.stop().await;
}

/// An alteration gives a unit's running branches to the unit's next task. They count as active from
/// then on, also where no record came, so the list says something else and gets the next revision.
#[nervix_primitives::test]
async fn a_units_list_gets_a_new_revision_as_its_branches_go_to_its_next_task() {
    let mut unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    unit.end_transition();
    unit.store_crashed_unit(&tenant("gamma")).await;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let former = unit.restart(&input).await;
    let before = former.restored_lifecycle().await;

    let handed_over = former.handoff().await;
    let next = unit
        .fixture
        .start(&unit.runtime, &unit.domain, &input, handed_over);
    let after = next.restored_lifecycle().await;
    assert_ne!(
        after.payload, before.payload,
        "the branch counts as active since it was handed over"
    );
    assert!(after.lsm > before.lsm, "{} after {}", after.lsm, before.lsm);
    next.stop().await;
}
