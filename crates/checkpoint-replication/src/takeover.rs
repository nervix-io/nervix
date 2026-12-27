//! The revision under which a unit keeps state that it takes over from another unit.

use meticulous::OptionExt as _;
use nervix_models::{CheckpointLineage, CheckpointRevision};

#[cfg(kani)]
mod kani_proofs;

/// The revision under which a unit keeps the state of a key that it takes over from another unit,
/// which released the state as `released`.
///
/// `history` is the owner history in which the unit forms its own state, and `kept` the newest
/// checkpoint of the key that its node still stores under the unit, from the last time the unit had
/// the key.
///
/// The copy changes to `history`. The histories of two units say nothing about each other. That of
/// the other unit can be the later one, as when a smaller partition count gives the key back to a
/// partition that is older than the one it leaves. In that history the copy would count as newer
/// than everything the unit saves of the key from then on: the unit's store would refuse those
/// saves, and no replica would fetch them.
///
/// The copy keeps its number unless the unit kept the same or a greater one in the same history.
/// Replicas of the unit can still store that earlier state, and inside one history only the number
/// tells them which state is newer. A key that began anew elsewhere comes back with a small number.
/// The copy then takes the number after the kept one. No replica stores a greater one than the
/// unit's node, which stores each revision before it offers it.
pub fn taken_over_revision(
    released: CheckpointRevision,
    history: CheckpointLineage,
    kept: Option<CheckpointRevision>,
) -> CheckpointRevision {
    let Some(kept) = kept else {
        return CheckpointRevision::new(history, released.lsm);
    };
    if kept.lineage != history || kept.lsm < released.lsm {
        return CheckpointRevision::new(history, released.lsm);
    }
    let next = kept
        .lsm
        .checked_add(1)
        .assured("a state store cannot persist 2^64 changes in the lifetime of a node");
    CheckpointRevision::new(history, next)
}

#[cfg(test)]
#[path = "takeover_tests.rs"]
mod tests;
