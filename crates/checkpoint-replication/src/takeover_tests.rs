use nervix_models::{CheckpointLineage, CheckpointRevision};

use super::taken_over_revision;

/// The history in which the unit that takes the key over forms its state.
const HISTORY: CheckpointLineage = CheckpointLineage::new(10);

/// A history that began before [`HISTORY`].
const EARLIER: CheckpointLineage = CheckpointLineage::new(9);

/// A history that began after [`HISTORY`], as that of a partition that was added later.
const LATER: CheckpointLineage = CheckpointLineage::new(20);

const fn revision(history: CheckpointLineage, lsm: u64) -> CheckpointRevision {
    CheckpointRevision::new(history, lsm)
}

#[test]
fn state_of_another_unit_changes_to_the_history_of_the_unit_that_takes_it_over() {
    for other in [EARLIER, HISTORY, LATER] {
        assert_eq!(
            taken_over_revision(revision(other, 3), HISTORY, None),
            revision(HISTORY, 3)
        );
    }
}

#[test]
fn what_the_unit_saves_next_is_newer_than_the_state_it_took_over() {
    let taken_over = taken_over_revision(revision(LATER, 3), HISTORY, None);

    assert!(revision(HISTORY, 4) > taken_over);
}

#[test]
fn state_that_comes_back_is_newer_than_the_state_the_key_left_in_the_same_history() {
    let kept = Some(revision(HISTORY, 50));

    for (released, taken_over) in [(3, 51), (49, 51), (50, 51), (51, 51), (52, 52)] {
        assert_eq!(
            taken_over_revision(revision(LATER, released), HISTORY, kept),
            revision(HISTORY, taken_over),
            "the state came back with the number {released}"
        );
    }
}

#[test]
fn state_the_key_left_in_an_earlier_history_is_older_whatever_its_number() {
    let kept = revision(EARLIER, 50);

    let taken_over = taken_over_revision(revision(LATER, 3), HISTORY, Some(kept));

    assert_eq!(taken_over, revision(HISTORY, 3));
    assert!(taken_over > kept);
}
