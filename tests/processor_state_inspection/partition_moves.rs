//! Public inspection at the two controlled boundaries of a processor key's claim.
//!
//! Layer: test harness.
//! - **Owns.** Claim phase controls and exact per-partition inspection assertions.
//! - **Depends on.** The scenario fault injector and public typed inspection outcomes.
//! - **Must not know.** Runtime publications or checkpoint storage.

use cucumber::given;
use nervix_models::{DomainName, DomainNodeRef, ModelKind, ModelName};

use super::*;

fn processor(world: &ScenarioWorld, kind: &str) -> DomainNodeRef {
    let kind = match kind {
        "deduplicator" => ModelKind::Deduplicator,
        "window" => ModelKind::WindowProcessor,
        _ => panic!("the fixture names a supported processor"),
    };
    let domain = world
        .domain
        .parse::<DomainName>()
        .assured("the scenario creates a valid domain");
    let name = "remembered"
        .parse::<ModelName>()
        .assured("a valid fixture processor name");
    DomainNodeRef::node_in(domain, kind, name)
}

#[given(expr = "the {word} key claim is paused before install and before forget")]
fn arm(world: &mut ScenarioWorld, kind: String) {
    let processor = processor(world, &kind);
    world
        .fault_injection
        .pause_processor_partition_install(processor.clone());
    world
        .fault_injection
        .pause_processor_partition_forget(processor);
}

#[then(expr = "the {word} key claim reaches the {word} pause")]
async fn reached(world: &mut ScenarioWorld, kind: String, phase: String) {
    let processor = processor(world, &kind);
    let wait = async {
        match phase.as_str() {
            "install" => {
                world
                    .fault_injection
                    .wait_for_processor_partition_install(&processor)
                    .await
            }
            "forget" => {
                world
                    .fault_injection
                    .wait_for_processor_partition_forget(&processor)
                    .await
            }
            _ => panic!("the fixture names a supported claim phase"),
        }
    };
    nervix_primitives::time::timeout(Duration::from_secs(60), wait)
        .await
        .assured("the claim reaches its armed boundary");
}

#[when(expr = "the {word} key claim's {word} pause is released")]
fn release(world: &mut ScenarioWorld, kind: String, phase: String) {
    let processor = processor(world, &kind);
    match phase.as_str() {
        "install" => world
            .fault_injection
            .release_processor_partition_install(&processor),
        "forget" => world
            .fault_injection
            .release_processor_partition_forget(&processor),
        _ => panic!("the fixture names a supported claim phase"),
    }
}

#[then(expr = "the last processor state lists the moving branch under partition {int}")]
async fn one_partition(world: &mut ScenarioWorld, partition: u32) {
    let state = last_state(world).clone();
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("the inspection succeeded");
    };
    let rows = displayed_table_rows(table);
    let distinct_branches = rows
        .iter()
        .filter(|row| !row.branch.is_null())
        .map(|row| (row.partition, row.branch.to_string()))
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        distinct_branches.len(),
        2,
        "the released checkpoint is not another branch: {distinct_branches:?}"
    );
    let mut moving = std::collections::BTreeSet::new();
    for row in rows {
        if row.branch["tenant"] == "beta" {
            let found = row.partition.assured("parametrized row carries partition");
            moving.insert(nervix_models::Unit::partition(found));
        }
    }
    assert_eq!(
        moving,
        std::collections::BTreeSet::from([nervix_models::Unit::partition(partition)])
    );
}

#[then(expr = "the last processor state preserves both tenants' input values")]
async fn values(world: &mut ScenarioWorld) {
    let state = last_state(world).clone();
    let (table_name, value_field) = match processor_kind(&state) {
        ModelKind::Deduplicator => ("keys", "seq"),
        ModelKind::WindowProcessor => ("rows", "seq"),
        _ => panic!("the fixture inspects deduplicator keys or retained windows"),
    };
    let data_state = read_last_entity_table(world, table_name).await;
    let StateInspectionResult::Table(table) = &data_state.result else {
        panic!("the inspection succeeded");
    };
    let mut observed = BTreeMap::<String, std::collections::BTreeSet<i64>>::new();
    for row in displayed_table_rows(table) {
        let tenant = row.branch["tenant"]
            .as_str()
            .assured("the fixture's tenant is a string")
            .to_string();
        let value = row.fields[value_field]
            .as_i64()
            .assured("the fixture's values are I64");
        observed.entry(tenant).or_default().insert(value);
    }
    assert_eq!(
        observed,
        BTreeMap::from([
            ("beta".to_string(), std::collections::BTreeSet::from([1, 2])),
            ("eta".to_string(), std::collections::BTreeSet::from([10])),
        ])
    );
    if let ModelKind::WindowProcessor = processor_kind(&state) {
        let header_state = read_last_entity_table(world, "header").await;
        let StateInspectionResult::Table(header_table) = &header_state.result else {
            panic!("header table");
        };
        let header_rows = displayed_table_rows(header_table);
        assert_eq!(
            header_rows.len(),
            2,
            "the retained holder copy does not duplicate a branch header"
        );
        let mut window_bytes = 0_u64;
        for row in header_rows {
            let bytes = row.fields["state_bytes"]
                .as_u64()
                .assured("window headers report their production byte charge");
            assert!(
                bytes > 0,
                "each live window branch has positive byte charge"
            );
            window_bytes = window_bytes
                .checked_add(bytes)
                .assured("three fixture rows fit u64");
        }
        let described = describe_entity(world, &state.entity).await;
        assert!(
            window_bytes <= described.bytes,
            "deduplicated header bytes ({window_bytes}) stay within DESCRIBE raw bytes ({})",
            described.bytes
        );
    }
}
