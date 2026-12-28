//! The parts a generator unit keeps in its branches.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of instantiating a generator's parts, of the source row each holds for
//!   one occurrence, and of their end with the unit.
//! - **Depends on.** The partition's published view and the runtime's test fixtures.
//! - **Must not know.** Production control-plane orchestration or how a generator's routes run.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::ParseAsType;

use super::*;
use crate::{
    runtime::{
        materialized_snapshot::MaterializedGenerationRecord,
        parametrizer_partition::TestBranchPartition,
    },
    runtime_schema::RuntimeValue,
};

fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).assured("a test key has one field")
}

/// A generator unit over a partition of this node that holds `branches`.
fn generator(
    runtime: &Runtime,
    branches: impl IntoIterator<Item = (BranchKey, u64)>,
) -> (GeneratorParts, TestBranchPartition) {
    let domain = domain("default");
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let partition = runtime.install_test_branch_partition(
        &domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-1"),
        branches,
    );
    let parts = GeneratorParts::new(
        runtime,
        &domain,
        &named("synth"),
        Unit::SINGLE,
        Some(&parametrizer),
        2,
    );
    (parts, partition)
}

/// One materialized row of `key`'s branch, ingested at `nanos`.
fn record(key: &BranchKey, nanos: i64) -> MaterializedGenerationRecord {
    let batch = test_schema(&[("value", ParseAsType::I64)])
        .batch_from_test_rows([[("value".to_string(), RuntimeValue::I64(nanos))]])
        .assured("one test row forms a batch");
    let at = Timestamp::from_unix_nanos(nanos);
    let row = RuntimeRow::new(
        Arc::new(batch),
        0,
        RuntimeRecordMetadata::from_ingested_at_watermarks(at, at),
    )
    .assured("the batch has one row");
    MaterializedGenerationRecord {
        branch: Some(key.clone()),
        row,
        standing: Default::default(),
        _identity: None,
    }
}

/// The ingestion time of the source row each branch holds, which this takes.
fn take_sources(parts: &GeneratorParts) -> HashMap<String, Option<i64>> {
    let mut taken = HashMap::default();
    for branch in parts.branches().iter() {
        let key = branch.key.clone().assured("the generator is parametrized");
        let source = branch.with_state(parts, |state| state.source.take());
        let source = source.assured("the branch holds this unit's part");
        let at = source.map(|row| row.metadata().ingested_at_low_watermark().unix_nanos());
        taken.insert(key.as_str().to_string(), at);
    }
    taken
}

fn text(key: &BranchKey) -> String {
    key.as_str().to_string()
}

/// A branch gets its part, with a buffer for every route, as soon as the unit follows its creation.
/// Each occurrence offers a branch its newest row whatever order the rows arrive in, and a branch
/// without a row keeps an empty part.
#[nervix_primitives::test]
async fn each_branch_holds_its_own_newest_source_row() {
    let runtime = Runtime::default();
    let (acme, globex) = (tenant("acme"), tenant("globex"));
    let (mut parts, _partition) = generator(&runtime, [(acme.clone(), 1), (globex.clone(), 2)]);
    parts.follow().await;
    for branch in parts.branches().iter() {
        let routes = branch.with_state(&parts, |state| state.routes.len());
        assert_eq!(routes, Some(2));
    }

    let mut rows = vec![record(&acme, 20), record(&acme, 30), record(&acme, 10)].into();
    parts.offer_sources(&mut rows, &runtime.inner.events).await;

    let taken = take_sources(&parts);
    assert_eq!(taken.get(&text(&acme)), Some(&Some(30)));
    assert_eq!(taken.get(&text(&globex)), Some(&None));
}

/// An occurrence the unit does not evaluate leaves no row behind, so the next one samples its own.
#[nervix_primitives::test]
async fn a_skipped_occurrence_leaves_no_source_row() {
    let runtime = Runtime::default();
    let acme = tenant("acme");
    let (mut parts, _partition) = generator(&runtime, [(acme.clone(), 1)]);
    let mut rows = vec![record(&acme, 20)].into();
    parts.offer_sources(&mut rows, &runtime.inner.events).await;

    parts.withdraw_sources().await;

    assert_eq!(take_sources(&parts).get(&text(&acme)), Some(&None));
}

/// The unit's parts leave every branch when the unit ends, so a successor begins with its own and
/// a removed branch is not kept by a part nothing runs.
#[nervix_primitives::test]
async fn a_generators_parts_end_with_it() {
    let runtime = Runtime::default();
    let acme = tenant("acme");
    let (mut parts, _partition) = generator(&runtime, [(acme.clone(), 1)]);
    parts.follow().await;
    let held = match parts.branches() {
        GeneratorBranches::Parametrized(view) => view.parts(&acme),
        GeneratorBranches::Unparametrized(_) => None,
    };
    let held = held.assured("the view names acme");
    assert!(!held.is_empty(), "the unit instantiated its part");

    drop(parts);

    assert!(held.is_empty(), "nothing of the unit is left in the branch");
}

/// A branch removed from its partition while its route still holds buffered rows (such as a key
/// departing to another partition under `PARTITIONS INHERITED`) stays until those rows are
/// flushed, then leaves the view once `end_moved` runs.
#[nervix_primitives::test]
async fn a_removed_branch_that_holds_buffered_rows_stays_until_flushed() {
    let runtime = Runtime::default();
    let acme = tenant("acme");
    let (mut parts, partition) = generator(&runtime, [(acme.clone(), 1)]);
    parts.follow().await;

    let tracker = runtime.domain_ack_root_tracker(&domain("default"));
    let (acks, _completion) = AckSet::tracked_root(tracker);
    let row = test_runtime_row([("value".to_string(), RuntimeValue::I64(42))]);
    for branch in parts.branches().iter() {
        branch.with_state(&parts, |state| {
            state.route(0).pending.push(RelayMessage {
                key: Some(acme.clone()),
                record: row.clone(),
                acks: acks.clone(),
            });
        });
    }

    partition.publish(
        2,
        [(
            acme.clone(),
            1,
            nervix_interconnect::BranchDecisionKind::Remove,
        )],
    );
    parts.follow().await;

    let remaining = parts.branches().iter().collect::<Vec<_>>();
    assert_eq!(
        remaining.len(),
        1,
        "a removed branch with buffered rows must stay until the generator flushes them"
    );
    assert!(!remaining[0].decided);
    let pending = remaining[0]
        .with_state(&parts, |state| state.route(0).take_pending())
        .assured("the branch still holds this unit's part");
    assert_eq!(pending.len(), 1);

    parts.end_moved(&remaining[0]);
    parts.follow().await;
    assert_eq!(
        parts.branches().iter().count(),
        0,
        "once flushed, the departed branch leaves the view"
    );
}
