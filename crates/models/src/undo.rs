//! Undoing one write of a value that may have been written again since.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The rule that decides what undoing a write leaves of a value, and when undoing it
//!   would lose a later write.
//! - **Depends on.** Nothing but comparable values.
//! - **Must not know.** What the value is, who wrote it or why a write is undone.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

/// `current` with a write undone that left `written` where `put_back` was. Absent once what the
/// write changed was written otherwise.
pub(crate) fn undone<T: Clone + PartialEq>(current: &T, written: &T, put_back: &T) -> Option<T> {
    if written == put_back {
        return Some(current.clone());
    }
    if current == written {
        return Some(put_back.clone());
    }
    None
}

/// The entries of `current` with a write undone that left `written` where `put_back` was. An entry
/// the write created goes with whatever became of it. Absent once an entry the write changed or
/// removed was written otherwise.
pub(crate) fn undone_entries<K, V>(
    current: &BTreeMap<K, V>,
    written: &BTreeMap<K, V>,
    put_back: &BTreeMap<K, V>,
) -> Option<BTreeMap<K, V>>
where
    K: Clone + Ord,
    V: Clone + PartialEq,
{
    let mut entries = BTreeMap::new();
    for key in current.keys().chain(put_back.keys()) {
        let previous = put_back.get(key);
        let left = written.get(key);
        if previous.is_none() && left.is_some() {
            continue;
        }
        if let Some(entry) = undone(&current.get(key), &left, &previous)? {
            entries.insert(key.clone(), entry.clone());
        }
    }
    Some(entries)
}

/// The members of `current` with a write undone that left `written` where `put_back` was.
pub(crate) fn undone_members<T: Clone + Ord>(
    current: &BTreeSet<T>,
    written: &BTreeSet<T>,
    put_back: &BTreeSet<T>,
) -> BTreeSet<T> {
    let mut members = current.clone();
    for added in written.difference(put_back) {
        members.remove(added);
    }
    for removed in put_back.difference(written) {
        members.insert(removed.clone());
    }
    members
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_undone_value_is_put_back_kept_or_lost_to_a_later_write() {
        assert_eq!(undone(&2, &2, &1), Some(1), "nothing was written since");
        assert_eq!(undone(&3, &1, &1), Some(3), "the write left it alone");
        assert_eq!(
            undone(&3, &2, &1),
            None,
            "undoing would lose the later write"
        );
    }

    #[test]
    fn undone_entries_keep_what_others_wrote() {
        let put_back = BTreeMap::from([("kept", 1), ("changed", 1), ("removed", 1), ("later", 1)]);
        let written = BTreeMap::from([("kept", 1), ("changed", 2), ("created", 1), ("later", 1)]);
        let current = BTreeMap::from([
            ("kept", 1),
            ("changed", 2),
            ("created", 9),
            ("later", 5),
            ("since", 1),
        ]);

        assert_eq!(
            undone_entries(&current, &written, &put_back),
            Some(BTreeMap::from([
                ("kept", 1),
                ("changed", 1),
                ("removed", 1),
                ("later", 5),
                ("since", 1),
            ]))
        );

        let mut changed_again = current.clone();
        changed_again.insert("changed", 3);
        assert_eq!(undone_entries(&changed_again, &written, &put_back), None);
        let mut created_again = current;
        created_again.insert("removed", 1);
        assert_eq!(undone_entries(&created_again, &written, &put_back), None);
    }

    #[test]
    fn undone_members_keep_what_others_wrote() {
        let put_back = BTreeSet::from(["kept", "removed"]);
        let written = BTreeSet::from(["kept", "added"]);
        let current = BTreeSet::from(["added", "since"]);

        assert_eq!(
            undone_members(&current, &written, &put_back),
            BTreeSet::from(["removed", "since"])
        );
    }
}
