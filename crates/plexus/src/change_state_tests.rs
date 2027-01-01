use std::time::Duration;

use meticulous::ResultExt as _;
use nervix_models::{
    AssignmentTargetScope, DeduplicatorName, InferencerName, RelayName, ReordererName,
    StateInspectedProcessor, Statement,
};

use super::*;
use crate::statement::{parse_statement, suggest_statement};

fn parsed(source: &str) -> ChangeState {
    match parse_statement(source).unwrap_or_else(|error| panic!("{source}: {error:?}")) {
        Statement::ChangeState(change) => change,
        other => panic!("{source} changes state rows: {other:?}"),
    }
}

/// The `SET` list of `change` as its targets and the text of its values, in their order.
fn assigned(change: &ChangeState) -> Vec<(String, String)> {
    let StateRowChange::Update(assignments) = &change.change else {
        panic!("the change updates rows: {change:?}");
    };
    let mut assigned = Vec::new();
    for assignment in assignments.iter() {
        let value = nervix_models::expression_to_plexus(&assignment.value)
            .assured("the fixture value renders");
        assigned.push((assignment.target.to_string(), value));
    }
    assigned
}

fn deduplicator(name: &str) -> StateTableTarget {
    StateTableTarget::Processor(StateInspectedProcessor::Deduplicator(
        DeduplicatorName::parse(name).assured("the fixture name is valid"),
    ))
}

fn relay(name: &str) -> StateTableTarget {
    StateTableTarget::MaterializedRelay(RelayName::parse(name).assured("the fixture name is valid"))
}

fn inferencer(name: &str) -> StateTableTarget {
    StateTableTarget::Processor(StateInspectedProcessor::Inferencer(
        InferencerName::parse(name).assured("the fixture name is valid"),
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
    assert_eq!(delete.change, StateRowChange::Delete);
    assert_eq!(
        delete.where_clause,
        Some(crate::parse_expression("state.txn_id = 21234").assured("a valid condition"))
    );
    assert_eq!(delete.cancel_after, Some(Duration::from_millis(1500)));

    let delete =
        parsed("DELETE RELAY profiles MATERIALIZED STATE record WHERE branch.tenant = 'acme';");
    assert_eq!(delete.target, relay("profiles"));
    assert_eq!(delete.table.as_str(), "record");
    assert!(delete.where_clause.is_some());
    assert_eq!(delete.cancel_after, None);

    let delete = parsed(
        "DELETE INFERENCER running STATE state WHERE branch.tenant = 'acme' CANCEL AFTER 5s;",
    );
    assert_eq!(delete.target, inferencer("running"));
    assert_eq!(delete.table.as_str(), "state");
    assert_eq!(delete.change, StateRowChange::Delete);
    assert!(delete.where_clause.is_some());
    assert_eq!(delete.cancel_after, Some(Duration::from_secs(5)));
}

#[test]
fn an_update_names_its_graph_node_its_table_its_assignments_and_every_optional_clause() {
    let update = parsed(
        "UPDATE RELAY profiles MATERIALIZED STATE record SET enabled = false, label = \
         concat(branch.tenant, '-', state.label) WHERE state.quota > 10 CANCEL AFTER 1500ms;",
    );
    assert_eq!(update.target, relay("profiles"));
    assert_eq!(update.table.as_str(), "record");
    assert_eq!(
        assigned(&update),
        [
            ("enabled".to_string(), "FALSE".to_string()),
            (
                "label".to_string(),
                "concat(branch.tenant, '-', state.label)".to_string()
            ),
        ]
    );
    assert_eq!(
        update.where_clause,
        Some(crate::parse_expression("state.quota > 10").assured("a valid condition"))
    );
    assert_eq!(update.cancel_after, Some(Duration::from_millis(1500)));

    let update = parsed("update relay profiles materialized state record set enabled = true");
    assert_eq!(
        assigned(&update),
        [("enabled".to_string(), "TRUE".to_string())]
    );
    assert_eq!(update.where_clause, None);
    assert_eq!(update.cancel_after, None);

    let update = parsed(
        "UPDATE INFERENCER running STATE state SET total = [0.0, 0.0], count = state.count + 1.0 \
         WHERE branch.tenant = 'acme' CANCEL AFTER 2s;",
    );
    assert_eq!(update.target, inferencer("running"));
    assert_eq!(update.table.as_str(), "state");
    assert_eq!(
        assigned(&update),
        [
            ("total".to_string(), "[0.0, 0.0]".to_string()),
            ("count".to_string(), "state.count + 1.0".to_string()),
        ]
    );
    assert!(update.where_clause.is_some());
    assert_eq!(update.cancel_after, Some(Duration::from_secs(2)));
    let canonical = nervix_models::Statement::ChangeState(update.clone())
        .to_canonical_plexus()
        .assured("inferencer UPDATE renders canonically");
    assert_eq!(parsed(&canonical), update);
}

/// Planning refuses a field that is no part of the record, and names what the record offers. The
/// grammar keeps what the statement wrote, in its order, a field assigned twice included.
#[test]
fn an_update_keeps_its_assignments_in_order_with_the_targets_it_wrote() {
    let update = parsed(
        "UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1, branch.tenant = 'x', \
         `set` = 2, quota = state.quota + 1;",
    );
    let StateRowChange::Update(assignments) = &update.change else {
        panic!("the change updates rows: {update:?}");
    };
    let targets = assignments
        .iter()
        .map(|assignment| (assignment.target.scope, assignment.target.field.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(
        targets,
        [
            (AssignmentTargetScope::Bare, "quota"),
            (AssignmentTargetScope::Branch, "tenant"),
            (AssignmentTargetScope::Bare, "set"),
            (AssignmentTargetScope::Bare, "quota"),
        ]
    );
}

/// A word that begins one of the statement's clauses is a field wherever a value or a target
/// belongs, so the clause begins only after a complete assignment.
#[test]
fn a_clause_word_inside_the_set_list_is_a_field_of_the_record() {
    let update = parsed(
        "UPDATE RELAY profiles MATERIALIZED STATE record SET `where` = state.set, cancel = \
         state.where WHERE state.cancel = 1;",
    );
    assert_eq!(
        assigned(&update),
        [
            ("`where`".to_string(), "state.set".to_string()),
            ("cancel".to_string(), "state.where".to_string()),
        ]
    );
    assert_eq!(
        update.where_clause,
        Some(crate::parse_expression("state.cancel = 1").assured("a valid condition"))
    );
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
fn a_change_names_a_table_of_every_kind_a_read_names() {
    for (head, table) in [
        ("INFERENCER held", "state"),
        ("REORDERER held", "pending"),
        ("CORRELATOR held", "left"),
        ("DEDUPLICATOR held", "keys"),
        ("WINDOW PROCESSOR held", "rows"),
    ] {
        let read = match parse_statement(&format!("SHOW {head} STATE {table};"))
            .assured("the read of the same table")
        {
            Statement::ShowProcessorState(show) => StateTableTarget::Processor(show.processor),
            other => panic!("a processor state read: {other:?}"),
        };
        for change in [
            format!("DELETE {head} STATE {table};"),
            format!("UPDATE {head} STATE {table} SET field = 1;"),
        ] {
            let change = parsed(&change);
            assert_eq!(change.target, read);
            assert_eq!(change.table.as_str(), table);
        }
    }
}

#[test]
fn a_change_renders_the_text_that_parses_back_to_it() {
    for text in [
        "DELETE DEDUPLICATOR seen STATE keys;",
        "DELETE DEDUPLICATOR seen STATE keys WHERE state.txn_id = 21234;",
        "DELETE DEDUPLICATOR seen STATE keys CANCEL AFTER 2m;",
        "DELETE RELAY profiles MATERIALIZED STATE record WHERE partition = 3 AND branch.tenant = \
         'acme' CANCEL AFTER 1500ms;",
        "DELETE WINDOW PROCESSOR latency STATE accumulators;",
        "UPDATE RELAY profiles MATERIALIZED STATE record SET enabled = FALSE;",
        "UPDATE RELAY profiles MATERIALIZED STATE record SET enabled = FALSE WHERE branch.tenant \
         = 'acme';",
        "UPDATE RELAY profiles MATERIALIZED STATE record SET quota = state.quota * 2, `set` = \
         leak_sensitive(state.token), quota = NULL CANCEL AFTER 2m;",
        "UPDATE RELAY profiles MATERIALIZED STATE record SET note = concat(branch.tenant, ', ', \
         state.note), branch.tenant = 'x' WHERE partition = 3 CANCEL AFTER 1500ms;",
        "UPDATE INFERENCER score STATE state SET hidden = NULL;",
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
#[case::delete_with_a_set_list("DELETE RELAY profiles MATERIALIZED STATE record SET quota = 1;")]
#[case::update_without_a_table("UPDATE RELAY profiles MATERIALIZED STATE SET quota = 1;")]
#[case::update_without_a_set_list("UPDATE RELAY profiles MATERIALIZED STATE record;")]
#[case::update_with_a_condition_alone(
    "UPDATE RELAY profiles MATERIALIZED STATE record WHERE state.quota = 1;"
)]
#[case::empty_set_list("UPDATE RELAY profiles MATERIALIZED STATE record SET;")]
#[case::set_list_before_the_table("UPDATE RELAY profiles MATERIALIZED STATE SET quota = 1 record;")]
#[case::target_without_a_value("UPDATE RELAY profiles MATERIALIZED STATE record SET quota;")]
#[case::value_without_a_target("UPDATE RELAY profiles MATERIALIZED STATE record SET = 1;")]
#[case::empty_value("UPDATE RELAY profiles MATERIALIZED STATE record SET quota = ;")]
#[case::trailing_comma("UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1,;")]
#[case::missing_comma("UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1 tier = 2;")]
#[case::repeated_set("UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1 SET tier = 2;")]
#[case::state_target("UPDATE RELAY profiles MATERIALIZED STATE record SET state.quota = 1;")]
#[case::set_list_after_the_condition(
    "UPDATE RELAY profiles MATERIALIZED STATE record WHERE state.quota = 1 SET quota = 2;"
)]
#[case::set_list_after_the_limit(
    "UPDATE RELAY profiles MATERIALIZED STATE record CANCEL AFTER 1s SET quota = 2;"
)]
#[case::inherited_fields(
    "UPDATE RELAY profiles MATERIALIZED STATE record INHERIT ALL SET quota = 1;"
)]
#[case::invocation("UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1 INVOKE f();")]
#[case::forced_update_limit(
    "UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1 ENFORCE AFTER 1s;"
)]
#[case::page_of_an_update("UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1 LIMIT 1;")]
#[case::update_without_materialized("UPDATE RELAY profiles STATE record SET quota = 1;")]
#[case::update_of_a_kind_without_state_tables("UPDATE JUNCTION copy STATE keys SET quota = 1;")]
#[case::update_of_a_wasm_processor("UPDATE WASM PROCESSOR guest STATE keys SET quota = 1;")]
fn a_malformed_change_is_refused(#[case] source: &str) {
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

    assert_eq!(
        suggest_statement("DELETE ", "DELETE ".len()),
        [
            "CORRELATOR",
            "DEDUPLICATOR",
            "INFERENCER",
            "RELAY",
            "REORDERER",
            "USER",
            "WASM PROCESSOR",
            "WINDOW PROCESSOR",
        ],
        "\"DELETE \""
    );
    assert_eq!(
        suggest_statement("UPDATE ", "UPDATE ".len()),
        [
            "CORRELATOR",
            "DEDUPLICATOR",
            "INFERENCER",
            "RELAY",
            "REORDERER",
            "WASM PROCESSOR",
            "WINDOW PROCESSOR",
        ],
        "\"UPDATE \""
    );
}

#[test]
fn a_wasm_processor_change_parses_and_completes_like_other_state_tables() {
    let delete = parsed(
        "DELETE WASM PROCESSOR scorer STATE profiles WHERE branch.user_id = 102 CANCEL AFTER 5s;",
    );
    assert_eq!(
        delete.target,
        StateTableTarget::Processor(StateInspectedProcessor::WasmProcessor(
            nervix_models::WasmProcessorName::parse("scorer").assured("the fixture name is valid")
        ))
    );
    assert_eq!(delete.table.as_str(), "profiles");
    assert_eq!(delete.change, StateRowChange::Delete);
    assert_eq!(delete.cancel_after, Some(Duration::from_secs(5)));

    let update = parsed(
        "UPDATE WASM PROCESSOR scorer STATE profiles SET risk_tier = 'low', score = state.score + \
         1 WHERE branch.user_id = 102;",
    );
    assert_eq!(
        update.target,
        StateTableTarget::Processor(StateInspectedProcessor::WasmProcessor(
            nervix_models::WasmProcessorName::parse("scorer").assured("the fixture name is valid")
        ))
    );
    assert_eq!(update.table.as_str(), "profiles");
    assert_eq!(
        assigned(&update),
        [
            ("risk_tier".to_string(), "'low'".to_string()),
            ("score".to_string(), "state.score + 1".to_string()),
        ]
    );
    assert!(update.where_clause.is_some());
    assert_eq!(update.cancel_after, None);

    assert_eq!(
        suggest_statement("DELETE WASM PROCESSOR ", "DELETE WASM PROCESSOR ".len()),
        ["ref:wasm_processor"]
    );
    assert_eq!(
        suggest_statement(
            "DELETE WASM PROCESSOR scorer STATE ",
            "DELETE WASM PROCESSOR scorer STATE ".len()
        ),
        ["ref:state_table"]
    );
    assert_eq!(
        suggest_statement(
            "UPDATE WASM PROCESSOR scorer STATE ",
            "UPDATE WASM PROCESSOR scorer STATE ".len()
        ),
        ["ref:state_table"]
    );
    assert_eq!(
        suggest_statement(
            "UPDATE WASM PROCESSOR scorer STATE profiles ",
            "UPDATE WASM PROCESSOR scorer STATE profiles ".len()
        ),
        ["SET"]
    );
    assert_eq!(
        suggest_statement(
            "UPDATE WASM PROCESSOR scorer STATE profiles SET ",
            "UPDATE WASM PROCESSOR scorer STATE profiles SET ".len()
        ),
        ["set_assignments"]
    );
}

/// `SET` is the one clause an update cannot do without, so nothing else follows the table's name.
/// Another assignment or a later clause may follow each finished one.
#[test]
fn completion_leads_through_an_update_and_its_set_list() {
    const RECORD: &str = "UPDATE RELAY profiles MATERIALIZED STATE record ";
    let after_assignment = vec![",", ";", "CANCEL AFTER", "WHERE"];
    for (written, expected) in [
        ("", vec!["SET"]),
        ("S", vec!["SET"]),
        ("SET ", vec!["set_assignments"]),
        ("SET quota = 1 ", after_assignment.clone()),
        ("SET quota = (state.quota + 1) ", after_assignment.clone()),
        ("SET quota = 1, ", vec!["set_assignments"]),
        ("SET quota = 1, tier = 'gold' ", after_assignment),
        ("SET quota = 1 WH", vec!["WHERE"]),
        ("SET quota = 1 WHERE ", vec!["where_expression"]),
        (
            "SET quota = 1 WHERE state.quota > 1 ",
            vec![";", "CANCEL AFTER"],
        ),
        ("SET quota = 1 CANCEL AFTER 5s ", vec![";"]),
        ("SET quota = 1;", Vec::new()),
    ] {
        let input = format!("{RECORD}{written}");
        assert_eq!(
            suggest_statement(&input, input.len()),
            expected,
            "{input:?}"
        );
    }

    let input = "UPDATE RELAY profiles MATERIALIZED STATE ";
    assert_eq!(suggest_statement(input, input.len()), ["ref:state_table"]);
}

#[test]
fn completion_reads_what_a_change_says_of_itself_so_far() {
    let written = |source: &str| {
        let tokens = crate::parser_support::completion_tokens(source)
            .unwrap_or_else(|| panic!("{source} lexes"));
        written_change(&tokens)
    };

    let change = written("DELETE DEDUPLICATOR seen STATE").assured("the delete names its node");
    assert_eq!(change.operation, StateChangeOperation::Delete);
    assert_eq!(change.target, deduplicator("seen"));
    assert_eq!(change.table, None);
    assert!(!change.assigning);

    let change = written("DELETE REORDERER held STATE pending WHERE state.")
        .assured("the delete names its table");
    assert_eq!(
        change.target,
        StateTableTarget::Processor(StateInspectedProcessor::Reorderer(
            ReordererName::parse("held").assured("the fixture name is valid")
        ))
    );
    assert_eq!(
        change.table,
        Some(FieldName::parse("pending").assured("the fixture name is valid"))
    );
    assert!(!change.assigning);

    for (clauses, assigning) in [
        ("", false),
        ("SET", true),
        ("SET quota = ", true),
        ("SET quota = state.", true),
        ("SET quota = 1, tier = lower(", true),
        ("SET quota = 1 WHERE state.", false),
        ("SET quota = 1 CANCEL AFTER", false),
        ("WHERE", false),
    ] {
        let source = format!("UPDATE RELAY profiles MATERIALIZED STATE record {clauses}");
        let change = written(&source).assured("the update names its table");
        assert_eq!(change.operation, StateChangeOperation::Update);
        assert_eq!(change.target, relay("profiles"));
        assert_eq!(change.assigning, assigning, "{source:?}");
    }

    for other in [
        "DELETE DEDUPLICATOR seen",
        "SHOW DEDUPLICATOR seen STATE keys",
        "DELETE SUBSCRIPTION seen",
        "UPDATE RELAY profiles MATERIALIZED",
    ] {
        assert!(written(other).is_none(), "{other:?}");
    }
}
