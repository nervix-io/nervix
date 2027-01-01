//! Layer: verification harness.
//! Owns: how rows statements changed are counted, rendered and withdrawn.
//! Depends on: the state change family and its registry.
//! Must not know: how a statement changes rows.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the state change counters")
)]

use nervix_models::{ModelKind, ModelName, ProcessorStateSection};

use super::*;

const KEYS: StateTable = StateTable::Section(ProcessorStateSection::Keys);

fn node(kind: ModelKind, name: &str) -> DomainNodeRef {
    let domain = DomainName::parse("shop").expect("a valid domain");
    let name = ModelName::parse(name).expect("a valid node name");
    DomainNodeRef::new(domain, NodeRef::new(kind, name))
}

fn deleted(table: StateTable, outcome: ChangedRowsOutcome, rows: u64) -> ChangedRows {
    ChangedRows {
        table: nervix_models::ChangedStateTable::Builtin(table),
        operation: StateChangeOperation::Delete,
        outcome,
        rows,
    }
}

fn updated(outcome: ChangedRowsOutcome, rows: u64) -> ChangedRows {
    ChangedRows {
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Record),
        operation: StateChangeOperation::Update,
        outcome,
        rows,
    }
}

/// The family's series as `label=value` text, each with its total.
fn rendered(registry: &Registry) -> Vec<(String, f64)> {
    let mut series = Vec::new();
    for family in registry.gather() {
        if family.name() != STATE_ROWS_CHANGED_TOTAL {
            continue;
        }
        for metric in family.get_metric() {
            let labels = metric
                .get_label()
                .iter()
                .map(|label| format!("{}={}", label.name(), label.value()))
                .collect::<Vec<_>>();
            series.push((labels.join(" "), metric.get_counter().value()));
        }
    }
    series.sort_by(|left, right| left.0.cmp(&right.0));
    series
}

#[test]
fn a_node_exposes_the_rows_changed_in_each_table_by_how_the_statements_ended() {
    let registry = Registry::new();
    let metrics = StateChangeMetrics::register(&registry);
    let seen = StateChangeMetrics::node(&metrics, node(ModelKind::Deduplicator, "seen_txns"));
    let profiles = StateChangeMetrics::node(&metrics, node(ModelKind::Relay, "profiles"));
    assert!(rendered(&registry).is_empty(), "nothing was changed yet");

    seen.count(deleted(KEYS, ChangedRowsOutcome::Applied, 5));
    seen.count(deleted(KEYS, ChangedRowsOutcome::Applied, 12));
    seen.count(deleted(KEYS, ChangedRowsOutcome::Cancelled, 2));
    seen.count(deleted(KEYS, ChangedRowsOutcome::Failed, 0));
    profiles.count(deleted(StateTable::Record, ChangedRowsOutcome::Failed, 3));
    profiles.count(updated(ChangedRowsOutcome::Applied, 6));
    profiles.count(updated(ChangedRowsOutcome::Applied, 1));
    let series = |text: &str, total: f64| (text.to_owned(), total);
    assert_eq!(
        rendered(&registry),
        [
            series(
                "domain=shop node=profiles node_kind=relay operation=delete outcome=failed \
                 table=record",
                3.0
            ),
            series(
                "domain=shop node=profiles node_kind=relay operation=update outcome=applied \
                 table=record",
                7.0
            ),
            series(
                "domain=shop node=seen_txns node_kind=deduplicator operation=delete \
                 outcome=applied table=keys",
                17.0
            ),
            series(
                "domain=shop node=seen_txns node_kind=deduplicator operation=delete \
                 outcome=cancelled table=keys",
                2.0
            ),
        ]
    );
}

#[test]
fn describe_names_each_table_operation_and_outcome_that_changed_a_row() {
    let metrics = RuntimeMetrics::default();
    let DomainNodeRef { domain, node } = node(ModelKind::Deduplicator, "seen_txns");
    let seen = metrics.node_state_changes(&domain, &node);
    let here = ClusterNodeName::parse("node-1").expect("a valid cluster node name");
    assert!(seen.describe_lines(Some(&here)).is_empty());

    seen.count(deleted(KEYS, ChangedRowsOutcome::Applied, 17));
    seen.count(deleted(KEYS, ChangedRowsOutcome::Failed, 1));
    assert_eq!(
        seen.describe_lines(Some(&here)),
        [
            "state_changes:",
            "  state_rows_changed_total table=keys operation=delete outcome=applied \
             physical_node=node-1 total=17",
            "  state_rows_changed_total table=keys operation=delete outcome=failed \
             physical_node=node-1 total=1",
        ]
    );
}

#[test]
fn a_node_counts_on_until_its_last_holder_leaves_and_then_starts_anew() {
    let registry = Registry::new();
    let metrics = StateChangeMetrics::register(&registry);
    let seen_txns = node(ModelKind::Deduplicator, "seen_txns");
    let installed = StateChangeMetrics::node(&metrics, seen_txns.clone());
    installed.count(deleted(KEYS, ChangedRowsOutcome::Applied, 4));
    let next = StateChangeMetrics::node(&metrics, seen_txns.clone());
    drop(installed);
    next.count(deleted(KEYS, ChangedRowsOutcome::Applied, 1));
    let totals = |registry: &Registry| {
        rendered(registry)
            .into_iter()
            .map(|(_, total)| total)
            .collect::<Vec<_>>()
    };
    assert_eq!(totals(&registry), [5.0], "the next revision counts on");

    drop(next);
    assert!(
        totals(&registry).is_empty(),
        "the series leave with the node"
    );
    assert!(metrics.nodes.is_empty());
    let renewed = StateChangeMetrics::node(&metrics, seen_txns);
    renewed.count(deleted(KEYS, ChangedRowsOutcome::Applied, 1));
    assert_eq!(totals(&registry), [1.0]);
}
