//! Owner tests: what selecting a materialized page charges against what its parts allocate.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The key catalog's charge measured against the catalog the walk builds.
//! - **Depends on.** The selection's charge rules and the test build's counting allocator.
//! - **Must not know.** Sessions, the interconnect or the coordinator.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    BranchKeyFingerprint, ExternalPartition, InheritedPartitionOrigin, PartitionEpochNumber,
    StateInspectionKeyCatalog, Unit,
};

use super::{KeyCatalogForm, SelectionNeed};

/// The fingerprint of the `index`th key, as scattered as a branch key's fingerprint is.
fn fingerprint(index: usize) -> BranchKeyFingerprint {
    BranchKeyFingerprint::of_canonical_text(&format!("{{\"tenant\":\"{index}\"}}"))
}

/// The origin an inherited key was admitted under.
fn origin(index: usize) -> InheritedPartitionOrigin {
    InheritedPartitionOrigin {
        partition: ExternalPartition::new(u32::try_from(index % 7).assured("a small partition")),
        epoch: PartitionEpochNumber::FIRST,
        unit: Unit::SINGLE,
    }
}

/// A requested key catalog is charged what the catalog of the unit's keys allocates, by the
/// representation its relay's parametrization gives it: never less, and not dozens of times more.
#[test]
fn a_requested_key_catalog_is_charged_what_its_keys_allocate() {
    for form in [KeyCatalogForm::Direct, KeyCatalogForm::Inherited] {
        for keys in [1_usize, 10, 100, 1000, 4097] {
            catalog_is_charged_what_it_allocates(form, keys);
        }
    }
}

/// The catalog of `keys` keys of `form`, built as the walk builds it, is charged at least what it
/// allocates and at most twice that.
fn catalog_is_charged_what_it_allocates(form: KeyCatalogForm, keys: usize) {
    let entries = (0..keys)
        .map(|index| {
            let origin = match form {
                KeyCatalogForm::Direct => None,
                KeyCatalogForm::Inherited => Some(origin(index)),
            };
            (fingerprint(index), origin)
        })
        .collect::<Vec<_>>();
    let (built, catalog) = alloc_count::alloc_count!({
        let mut catalog = StateInspectionKeyCatalog::requested();
        for (key, origin) in &entries {
            catalog.insert(*key, *origin);
        }
        catalog
    });
    assert_eq!(catalog.len(), keys, "every key is catalogued");
    let allocated = u64::try_from(built.bytes_allocated + built.bytes_reallocated)
        .assured("a test catalog's allocations fit u64");
    let need = SelectionNeed::of(keys, 1, u64::MAX, Some(form))
        .assured("a test catalog's charge fits u64");
    assert!(
        need.catalog >= allocated,
        "a {form:?} catalog of {keys} keys is charged {} bytes and allocates {allocated}",
        need.catalog
    );
    let twice = allocated
        .checked_mul(2)
        .assured("a test catalog's allocations doubled fit u64");
    assert!(
        need.catalog <= twice,
        "a {form:?} catalog of {keys} keys is charged {} bytes, more than twice the {allocated} \
         it allocates",
        need.catalog
    );
}
