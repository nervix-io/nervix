//! What one unit of a materialized relay answers a count, and a listing of its keys, with.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** That a count covers every record the unit holds and takes no memory for them, that
//!   it takes a stored copy for the unit's state only in a stopped domain, that it counts the copies
//!   its reader chose between the units and refuses when the keys changed since, that a listing of
//!   keys names those of both kinds of partitions, and that it is charged what it allocates.
//! - **Depends on.** A relay's installed and stored records, bounded execution and the test build's
//!   counting allocator.
//! - **Must not know.** Sessions, the interconnect, or how the units' counts are added up.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU16;

use meticulous::ResultExt as _;
use nervix_models::{
    ExternalPartition, InheritedPartitionOrigin, NodeUnitRef, PartitionEpochNumber,
    ResidentStateMemory, ResolvedParametrizerPartitions, ScheduledUnit,
};

use super::*;
use crate::runtime::{
    state_table_read::fixtures::{
        RecordedRelay, TableNode, hold_all_but, moved_here, persistent_runtime, tenant,
        text_record, text_schema,
    },
    test_fixtures::inherited_tenant_key,
};

/// How long the text of each record is.
const TEXT_BYTES: usize = 1024;

async fn count(
    node: &TableNode,
    filter: Option<MaterializedPartitionFilter>,
) -> CountResult<StateInspectionCounts> {
    let runtime = &node.runtime;
    let relay = RelayName::from(&node.node.identifier);
    runtime
        .count_materialized_state(
            runtime.inspection_executor(),
            &node.domain,
            &relay,
            Unit::SINGLE,
            filter,
        )
        .await
}

/// The catalog a unit names the branches `tenants` in.
fn catalog(tenants: &[&str]) -> StateInspectionKeyCatalog {
    let mut catalog = StateInspectionKeyCatalog::default();
    for name in tenants {
        catalog.insert(tenant(name).fingerprint(), None);
    }
    catalog
}

/// A count walks the records where they are, so it needs none of the memory they take.
#[nervix_primitives::test]
async fn a_count_covers_every_record_and_takes_no_memory_for_them() {
    let relay =
        RecordedRelay::of_texts(Runtime::default(), ["acme", "beta", "gamma"], TEXT_BYTES).await;
    // The one byte is the walk's place among the jobs.
    let _held = hold_all_but(
        relay.node.runtime.inspection_executor(),
        MemoryClass::Commands,
        1,
    );
    let counts = count(&relay.node, None)
        .await
        .assured("a unit counts the records it holds");
    let record = held_row_bytes(&text_record("p".repeat(TEXT_BYTES), 1));
    assert_eq!(counts.branches, 3);
    assert_eq!(counts.rows, 3);
    assert_eq!(counts.bytes, 3 * record);
    let memory = counts
        .resident_memory
        .assured("a relay reports the memory of its records");
    assert!(
        memory.shared_input_bytes >= counts.bytes,
        "each record keeps the batch it arrived in: {memory:?}"
    );
}

/// A count covers a unit that this node has installed as the committed state places it. Neither a
/// unit it never had nor one that left and came back is that.
#[nervix_primitives::test]
async fn a_unit_is_installed_once_the_node_has_it_as_it_is_placed_now() {
    let node = TableNode::unparametrized(Runtime::default(), ModelKind::Relay, "events");
    let has_installed = |unit: Unit, placed: &ScheduledUnit| {
        let unit = NodeUnitRef::new(node.node.clone(), unit);
        node.runtime.has_installed_unit(&node.domain, &unit, placed)
    };
    let [left, came_back] = ["the first move", "the second move"].map(moved_here);
    node.install_unit(Unit::SINGLE, &left);
    assert!(has_installed(Unit::SINGLE, &left));
    assert!(!has_installed(Unit::SINGLE, &came_back));
    assert!(!has_installed(Unit::partition(100), &left));
    node.install_unit(Unit::SINGLE, &came_back);
    assert!(has_installed(Unit::SINGLE, &came_back));
}

/// While the domain runs, the copy a node stored last can be from before the unit left it. A count
/// is refused until the node has the unit's state.
#[nervix_primitives::test]
async fn a_count_of_a_running_unit_takes_no_stored_copy_for_its_state() {
    let directory = tempfile::tempdir().assured("the test host has a temporary directory");
    let runtime = persistent_runtime(directory.path());
    let node = TableNode::of_tenants(runtime, ModelKind::Relay, "events", ["acme"]);
    let stored = [(Some("acme"), text_record("from before the unit left", 1))];
    node.store_records(&text_schema(), stored).await;
    let refused = count(&node, None).await.err();
    let refused = refused.assured("the node has no state of the unit installed");
    assert!(matches!(
        refused.current_context(),
        StateCountError::NotReady
    ));
}

/// A node whose domain is stopped counts the records of the copy it stored last. They take none of
/// its memory.
#[nervix_primitives::test]
async fn a_count_covers_the_stored_records_of_a_stopped_unit() {
    let directory = tempfile::tempdir().assured("the test host has a temporary directory");
    let runtime = persistent_runtime(directory.path());
    let node = TableNode::without_partition(runtime, ModelKind::Relay, "events");
    let text = "p".repeat(TEXT_BYTES);
    let records = [
        (Some("gamma"), text_record(text.clone(), 1)),
        (Some("acme"), text_record(text, 2)),
    ];
    let stored = records
        .iter()
        .map(|(_, row)| held_row_bytes(row))
        .sum::<u64>();
    node.stop_with_records(&text_schema(), records).await;
    let counts = count(&node, None)
        .await
        .assured("a node counts the records it stores");
    assert_eq!(
        counts,
        StateInspectionCounts {
            branches: 2,
            rows: 2,
            bytes: stored,
            resident_memory: Some(ResidentStateMemory::default()),
        }
    );
}

/// While the partitions of a relay move, two units may hold a copy of one branch. The reader picks
/// one of them by the keys each unit named, so a unit that holds other keys by now has to refuse.
#[nervix_primitives::test]
async fn a_count_follows_the_copies_its_reader_chose() {
    let relay =
        RecordedRelay::of_texts(Runtime::default(), ["acme", "beta", "gamma"], TEXT_BYTES).await;
    let filter = |named: &[&str]| MaterializedPartitionFilter {
        catalog: catalog(named),
        excluded: [tenant("beta").fingerprint()].into(),
    };
    let counts = count(&relay.node, Some(filter(&["acme", "beta", "gamma"])))
        .await
        .assured("the unit still holds the keys it named");
    assert_eq!((counts.branches, counts.rows), (2, 2));

    for named in [
        ["acme", "beta"].as_slice(),
        &["acme", "beta", "gamma", "new"],
    ] {
        let refused = count(&relay.node, Some(filter(named))).await.err();
        let refused = refused.assured("the unit named other keys than it holds");
        assert!(matches!(
            refused.current_context(),
            StateCountError::KeysChanged
        ));
    }
}

/// A unit names its keys within the memory its reader keeps for them, or says that they take more.
#[nervix_primitives::test]
async fn a_unit_names_its_keys_within_the_memory_kept_for_them() {
    let tenants = ["acme", "beta", "gamma"];
    let relay = RecordedRelay::of_texts(Runtime::default(), tenants, TEXT_BYTES).await;
    let runtime = &relay.node.runtime;
    let need = KeyCatalogForm::Direct
        .bytes(tenants.len())
        .assured("three keys have a size");
    let listing = async |max_bytes| {
        runtime
            .materialized_key_catalog(
                runtime.inspection_executor(),
                &relay.node.domain,
                &relay.relay,
                Unit::SINGLE,
                max_bytes,
            )
            .await
    };
    let named = listing(need).await.assured("the keys fit their memory");
    assert_eq!(named, catalog(&tenants));

    let refused = listing(need - 1).await.err();
    let refused = refused.assured("the keys take one byte more than they may");
    assert!(matches!(
        refused.current_context(),
        StateCountError::KeysTooLarge
    ));
}

/// The partitions of a relay can change between those its keys decide and those an external system
/// decides. Until every key has moved, a unit holds keys of both kinds and names each as it was
/// admitted.
#[nervix_primitives::test]
async fn a_unit_names_its_keys_while_the_kind_of_its_partitions_changes() {
    let two = NonZeroU16::new(2).assured("two is more than none");
    let own = ResolvedParametrizerPartitions::Direct(two);
    let external = ResolvedParametrizerPartitions::Inherited(two);
    for (former, current) in [(external, own), (own, external)] {
        nervix_primitives::task::consume_budget().await;
        let epoch = ParametrizerPartitionEpoch::changed(None, former, current);
        let runtime = Runtime::default();
        let node = TableNode::of_partitions(runtime.clone(), ModelKind::Relay, "events", epoch, []);
        let mut relay = RecordedRelay::of(node, &text_schema());
        let placed = tenant("acme");
        let produced = inherited_tenant_key("beta", 1, PartitionEpochNumber::FIRST);
        for key in [&placed, &produced] {
            nervix_primitives::task::consume_budget().await;
            let key = Some(key.clone());
            runtime
                .apply_materialized_stream_records(
                    &mut relay.records.state,
                    &key,
                    [text_record("held", 1)],
                )
                .await
                .assured("this node owns the relay's state");
        }
        let named = runtime
            .materialized_key_catalog(
                runtime.inspection_executor(),
                &relay.node.domain,
                &relay.relay,
                Unit::SINGLE,
                u64::MAX,
            )
            .await
            .assured("a unit names the keys of either kind");
        assert_eq!(named.len(), 2, "from {former:?} to {current:?}");
        for key in [&placed, &produced] {
            assert!(
                named.names(&key.fingerprint(), key.inherited_origin()),
                "from {former:?} to {current:?}: {key:?}"
            );
        }
    }
}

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

/// A key catalog is charged what the catalog of the unit's keys allocates, by the form it has from
/// the start, also when that form is for keys of both kinds: never less, and at most twice that.
#[test]
fn a_key_catalog_is_charged_what_its_keys_allocate() {
    for form in [KeyCatalogForm::Direct, KeyCatalogForm::Inherited] {
        for keys in [1_usize, 10, 100, 1000, 4097] {
            let entries = (0..keys)
                .map(|index| {
                    let origin = match form {
                        KeyCatalogForm::Direct => None,
                        // Every third key is one its own values place.
                        KeyCatalogForm::Inherited if index % 3 == 2 => None,
                        KeyCatalogForm::Inherited => Some(origin(index)),
                    };
                    (fingerprint(index), origin)
                })
                .collect::<Vec<_>>();
            let (built, catalog) = alloc_count::alloc_count!({
                let mut catalog = form.catalog();
                for (key, origin) in &entries {
                    catalog.insert(*key, *origin);
                }
                catalog
            });
            assert_eq!(catalog.len(), keys, "every key is cataloged");
            let allocated = u64::try_from(built.bytes_allocated + built.bytes_reallocated)
                .assured("a test catalog's allocations fit u64");
            let charged = form.bytes(keys).assured("a test catalog's charge fits u64");
            assert!(
                (allocated..=2 * allocated).contains(&charged),
                "a {form:?} catalog of {keys} keys is charged {charged} bytes and allocates \
                 {allocated}"
            );
        }
    }
}
