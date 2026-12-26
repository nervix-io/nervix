//! Prove which revision a unit gives state that it takes over from another unit.

use nervix_models::{CheckpointLineage, CheckpointRevision};

use super::taken_over_revision;

fn arbitrary_revision() -> CheckpointRevision {
    CheckpointRevision::new(CheckpointLineage::new(kani::any()), kani::any())
}

/// The place of `revision` in the order of all checkpoints of one unit, the history first and then
/// the number. One wide integer holds both, so this order shares no comparison with the decision or
/// with the revision's own order.
fn place(revision: CheckpointRevision) -> u128 {
    (u128::from(revision.lineage.raft_index()) << u64::BITS) | u128::from(revision.lsm)
}

#[kani::proof]
fn state_taken_over_is_newer_than_what_its_unit_kept() {
    let released = arbitrary_revision();
    let history = CheckpointLineage::new(kani::any());
    let kept = if kani::any() {
        Some(arbitrary_revision())
    } else {
        None
    };
    // The unit's store counts each change it persists, so it never reaches the last number.
    kani::assume(!matches!(kept, Some(kept) if kept.lineage == history && kept.lsm == u64::MAX));

    let taken_over = taken_over_revision(released, history, kept);

    kani::assert(
        taken_over.lineage == history,
        "the state changes to the history of the unit that takes it over",
    );
    kani::assert(
        taken_over.lsm >= released.lsm,
        "the state's number never falls",
    );
    match kept {
        Some(kept) if kept.lineage == history => {
            kani::assert(
                place(taken_over) > place(kept),
                "the state is newer than the one the unit kept in the same history",
            );
            kani::assert(
                taken_over.lsm == released.lsm
                    || u128::from(taken_over.lsm) == u128::from(kept.lsm) + 1,
                "a changed number is the one after the kept one",
            );
            kani::assert(
                taken_over.lsm == released.lsm || released.lsm <= kept.lsm,
                "the number changes only when it isn't newer than the kept one",
            );
        }
        Some(kept) => {
            kani::assert(
                taken_over.lsm == released.lsm,
                "a number kept in another history changes nothing",
            );
            kani::assert(
                kept.lineage > history || place(taken_over) > place(kept),
                "the state is newer than the one the unit kept in an earlier history",
            );
        }
        None => kani::assert(
            taken_over.lsm == released.lsm,
            "the number stays when the unit kept nothing",
        ),
    }

    kani::cover!(
        kept.is_none() && released.lineage > history,
        "the state comes from a later history, and the unit kept nothing"
    );
    kani::cover!(
        kept.is_none() && released.lsm == u64::MAX,
        "the greatest number stays when the unit kept nothing"
    );
    kani::cover!(
        matches!(kept, Some(kept) if kept.lineage == history && kept.lsm == released.lsm),
        "the unit kept the very number the state comes with"
    );
    kani::cover!(
        matches!(kept, Some(kept) if kept.lineage == history && kept.lsm < released.lsm),
        "the unit kept a smaller number"
    );
    kani::cover!(
        matches!(
            kept,
            Some(kept) if kept.lineage == history && kept.lsm == u64::MAX - 1 && released.lsm == 0
        ),
        "the state comes with the first number, and the unit kept the greatest that has a next one"
    );
    kani::cover!(
        matches!(kept, Some(kept) if kept.lineage < history && kept.lsm > released.lsm),
        "the unit kept a greater number in an earlier history"
    );
}
