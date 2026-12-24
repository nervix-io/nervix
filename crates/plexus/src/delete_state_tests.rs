use std::time::Duration;

use meticulous::ResultExt as _;
use nervix_models::{
    DeduplicatorName, RelayName, ReordererName, StateInspectedProcessor, StateTableTarget,
    Statement,
};

use super::*;
use crate::statement::{parse_statement, suggest_statement};

fn parsed(source: &str) -> DeleteState {
    match parse_statement(source).unwrap_or_else(|error| panic!("{source}: {error:?}")) {
        Statement::DeleteState(delete) => delete,
        other => panic!("{source} deletes state rows: {other:?}"),
    }
}

fn deduplicator(name: &str) -> StateTableTarget {
    StateTableTarget::Processor(StateInspectedProcessor::Deduplicator(
        DeduplicatorName::parse(name).assured("the fixture name is valid"),
    ))
}

#[test]
fn a_delete_names_its_graph_node_its_table_and_every_optional_clause() {
    let delete = parsed(
        "DELETE DEDUPLICATOR dedup_events STATE keys WHERE state.txn_id = 21234 CANCEL AFTER \
         1500ms;",
    );
    assert_eq!(delete.target, deduplicator("dedup_events"));
    assert_eq!(delete.table.as_str(), "keys");
    assert_eq!(
        delete.where_clause,
        Some(crate::parse_expression("state.txn_id = 21234").assured("a valid condition"))
    );
    assert_eq!(delete.cancel_after, Some(Duration::from_millis(1500)));

    let delete =
        parsed("DELETE RELAY profiles MATERIALIZED STATE record WHERE branch.tenant = 'acme';");
    assert_eq!(
        delete.target,
        StateTableTarget::MaterializedRelay(
            RelayName::parse("profiles").assured("the fixture name is valid")
        )
    );
    assert_eq!(delete.table.as_str(), "record");
    assert!(delete.where_clause.is_some());
    assert_eq!(delete.cancel_after, None);
}

#[test]
fn a_delete_without_a_condition_or_a_limit_carries_neither() {
    let delete = parsed("delete deduplicator seen state keys");
    assert_eq!(delete.target, deduplicator("seen"));
    assert_eq!(delete.where_clause, None);
    assert_eq!(delete.cancel_after, None);

    let delete = parsed("DELETE DEDUPLICATOR seen STATE keys CANCEL AFTER 0s;");
    assert_eq!(delete.where_clause, None);
    assert_eq!(delete.cancel_after, Some(Duration::ZERO));
}

/// Which tables accept a change is a fact of the state declaration, which planning reads: the
/// grammar names every kind whose state a statement reads as tables, so the refusal can say which
/// tables of the kind accept what.
#[test]
fn a_delete_names_a_table_of_every_kind_a_read_names() {
    for (head, table) in [
        ("INFERENCER held", "state"),
        ("REORDERER held", "pending"),
        ("CORRELATOR held", "left"),
        ("DEDUPLICATOR held", "keys"),
        ("WINDOW PROCESSOR held", "rows"),
    ] {
        let delete = parsed(&format!("DELETE {head} STATE {table};"));
        let read = match parse_statement(&format!("SHOW {head} STATE {table};"))
            .assured("the read of the same table")
        {
            Statement::ShowProcessorState(show) => show.processor,
            other => panic!("a processor state read: {other:?}"),
        };
        assert_eq!(delete.target, StateTableTarget::Processor(read));
    }
}

#[test]
fn a_delete_renders_the_text_that_parses_back_to_it() {
    for text in [
        "DELETE DEDUPLICATOR seen STATE keys;",
        "DELETE DEDUPLICATOR seen STATE keys WHERE state.txn_id = 21234;",
        "DELETE DEDUPLICATOR seen STATE keys CANCEL AFTER 2m;",
        "DELETE RELAY profiles MATERIALIZED STATE record WHERE partition = 3 AND branch.tenant = \
         'acme' CANCEL AFTER 1500ms;",
        "DELETE WINDOW PROCESSOR latency STATE accumulators;",
    ] {
        let statement = parse_statement(text).assured("canonical text parses");
        assert_eq!(
            statement
                .to_canonical_plexus()
                .assured("literal clauses render"),
            text
        );
    }
}

#[rstest::rstest]
#[case::no_name("DELETE DEDUPLICATOR STATE keys;")]
#[case::no_state("DELETE DEDUPLICATOR seen;")]
#[case::no_table("DELETE DEDUPLICATOR seen STATE;")]
#[case::condition_in_place_of_the_table("DELETE DEDUPLICATOR seen STATE WHERE state.txn_id = 1;")]
#[case::limit_in_place_of_the_table("DELETE DEDUPLICATOR seen STATE CANCEL AFTER 1s;")]
#[case::materialized_processor("DELETE DEDUPLICATOR seen MATERIALIZED STATE keys;")]
#[case::relay_without_materialized("DELETE RELAY profiles STATE record;")]
#[case::empty_condition("DELETE DEDUPLICATOR seen STATE keys WHERE;")]
#[case::condition_after_the_limit(
    "DELETE DEDUPLICATOR seen STATE keys CANCEL AFTER 1s WHERE state.txn_id = 1;"
)]
#[case::forced_limit("DELETE DEDUPLICATOR seen STATE keys ENFORCE AFTER 1s;")]
#[case::repeated_limit("DELETE DEDUPLICATOR seen STATE keys CANCEL AFTER 1s CANCEL AFTER 2s;")]
#[case::limit_without_a_duration("DELETE DEDUPLICATOR seen STATE keys CANCEL AFTER;")]
#[case::negative_limit("DELETE DEDUPLICATOR seen STATE keys CANCEL AFTER -1s;")]
#[case::page("DELETE DEDUPLICATOR seen STATE keys LIMIT 10;")]
#[case::format("DELETE DEDUPLICATOR seen STATE keys FORMAT JSON;")]
#[case::branch_selection("DELETE DEDUPLICATOR seen STATE FOR ALL BRANCHES;")]
#[case::kind_without_state_tables("DELETE JUNCTION copy STATE keys;")]
#[case::wasm_processor("DELETE WASM PROCESSOR guest STATE keys;")]
#[case::two_tables("DELETE CORRELATOR settle STATE left, right;")]
fn a_malformed_delete_is_refused(#[case] source: &str) {
    assert!(parse_statement(source).is_err(), "{source}");
}

#[test]
fn completion_leads_through_a_delete_and_leaks_no_clause_of_a_read() {
    for (input, expected) in [
        ("DELETE RELAY ", vec!["ref:relay"]),
        ("DELETE RELAY profiles ", vec!["MATERIALIZED"]),
        ("DELETE RELAY profiles MATERIALIZED ", vec!["STATE"]),
        (
            "DELETE RELAY profiles MATERIALIZED STATE ",
            vec!["ref:state_table"],
        ),
        ("DELETE DEDUPLICATOR ", vec!["ref:deduplicator"]),
        ("DELETE DEDUPLICATOR seen ", vec!["STATE"]),
        ("DELETE DEDUPLICATOR seen STATE ", vec!["ref:state_table"]),
        (
            "DELETE DEDUPLICATOR seen STATE keys ",
            vec![";", "CANCEL AFTER", "WHERE"],
        ),
        (
            "DELETE DEDUPLICATOR seen STATE keys WHERE ",
            vec!["where_expression"],
        ),
        (
            "DELETE DEDUPLICATOR seen STATE keys WHERE state.txn_id = 1 ",
            vec![";", "CANCEL AFTER"],
        ),
        (
            "DELETE RELAY profiles MATERIALIZED STATE record WHERE (state.tier = 'wrong') ",
            vec![";", "CANCEL AFTER"],
        ),
        (
            "DELETE DEDUPLICATOR seen STATE keys CANCEL AFTER 5s ",
            vec![";"],
        ),
        (
            "DELETE DEDUPLICATOR seen STATE keys CAN",
            vec!["CANCEL AFTER"],
        ),
        ("DELETE DEDUPLICATOR seen STATE keys;", Vec::new()),
    ] {
        assert_eq!(suggest_statement(input, input.len()), expected, "{input:?}");
    }

    let head = "DELETE ";
    let kinds = suggest_statement(head, head.len());
    assert_eq!(
        kinds,
        [
            "CORRELATOR",
            "DEDUPLICATOR",
            "INFERENCER",
            "RELAY",
            "REORDERER",
            "WINDOW PROCESSOR",
        ]
    );
}

#[test]
fn completion_reads_the_head_before_and_after_the_table_is_named() {
    let head = |source: &str| {
        let tokens = crate::parser_support::completion_tokens(source)
            .unwrap_or_else(|| panic!("{source} lexes"));
        state_table_head(&tokens)
    };
    assert_eq!(
        head("DELETE DEDUPLICATOR seen STATE"),
        Some((deduplicator("seen"), None))
    );
    assert_eq!(
        head("DELETE REORDERER held STATE pending WHERE state."),
        Some((
            StateTableTarget::Processor(StateInspectedProcessor::Reorderer(
                ReordererName::parse("held").assured("the fixture name is valid")
            )),
            Some(FieldName::parse("pending").assured("the fixture name is valid"))
        ))
    );
    assert_eq!(head("DELETE DEDUPLICATOR seen"), None);
    assert_eq!(head("SHOW DEDUPLICATOR seen STATE keys"), None);
    assert_eq!(head("DELETE SUBSCRIPTION seen"), None);
}
