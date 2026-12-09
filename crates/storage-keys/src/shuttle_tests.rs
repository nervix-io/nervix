//! The production key publication under a use racing a key-source replacement.
//!
//! Outside the layer order: test harness.
//! - **Owns.** One use's coherent view across a replacement, and the removal every later use sees.
//! - **Depends on.** The production key set, publication and lease, selected threads and the
//!   model runner.
//! - **Must not know.** Files, documents, derivation outputs or library-internal memory ordering.

use std::collections::{BTreeMap, BTreeSet};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::secret::SecretBytes;
use nervix_model_harness::shuttle::check_dfs;
use nervix_primitives::{sync::Arc, thread};

use crate::{
    KeyKind, Name, ProviderState, StorageKeys,
    document::KeyAddress,
    keyset::{KeySet, Material, Resolved, ResolvedKey},
};

fn name(text: &str) -> Name {
    Name::new(text).assured("test names follow the name rule")
}

/// A set holding dictionary entries `entries`, each with generation `g` of secret `byte`.
fn set(entries: &[&str], byte: u8) -> KeySet {
    let mut keys = BTreeMap::new();
    for entry in entries {
        let mut generations = BTreeMap::new();
        generations.insert(
            name("g"),
            Material::Available(Arc::new(SecretBytes::copy_from(&[byte; 32]))),
        );
        keys.insert(
            KeyAddress {
                kind: KeyKind::Dictionary,
                name: name(entry),
            },
            ResolvedKey {
                active: name("g"),
                generations,
            },
        );
    }
    let resolved = Resolved {
        scope: name("scope"),
        metadata: Some(Material::Available(Arc::new(SecretBytes::copy_from(
            &[1; 32],
        )))),
        keys,
        files: BTreeSet::new(),
    };
    KeySet::adopt(resolved, None).assured("a set of valid entries adopts")
}

/// What one use observes through one lease: whether the removed entry is configured, and which
/// set's bytes the kept entry holds.
fn observe(keys: &StorageKeys) -> (bool, u8) {
    let lease = keys.lease();
    let set = lease
        .keys()
        .assured("a set is always adopted in this check");
    let removed_present = set.summary().dictionary == 2;
    let kept = set.generation_material(&name("kept"), &name("g"));
    let kept = kept.available().assured("both sets hold the kept entry");
    (removed_present, kept.expose()[0])
}

#[test]
fn shuttle_a_use_racing_a_replacement_sees_one_whole_set_and_later_uses_see_the_removal() {
    check_dfs(
        || {
            let keys = StorageKeys::new(ProviderState::Adopted {
                keys: Arc::new(set(&["kept", "removed"], 0xa)),
                refused: None,
            });
            let held = keys.lease();
            let replacement = set(&["kept"], 0xb);

            let writer_keys = keys.clone();
            let writer = thread::spawn(move || {
                writer_keys.publish(ProviderState::Adopted {
                    keys: Arc::new(replacement),
                    refused: None,
                });
            });
            let reader_keys = keys.clone();
            let reader = thread::spawn(move || observe(&reader_keys));
            writer.join().assured("the bounded writer completes");
            let observed = reader.join().assured("the bounded reader completes");

            // One use sees the set before or after the replacement, never a mixture.
            assert!(observed == (true, 0xa) || observed == (false, 0xb));
            // Every use that starts after the replacement was adopted sees the removal.
            assert_eq!(observe(&keys), (false, 0xb));
            // A use that leased before the replacement keeps its whole view until it ends.
            let held_set = held.keys().assured("the held lease keeps its set");
            assert_eq!(held_set.summary().dictionary, 2);
        },
        None,
    );
}
