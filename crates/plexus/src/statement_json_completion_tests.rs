//! Completion around the JSON extraction forms of a route expression.
//!
//! Layer: test harness.
//!
//! - **Owns.** Proving that a complete or unfinished JSON extraction leaves route completion where
//!   any other expression leaves it, and that a JSON value read offers its call and its declared
//!   type as a conversion does.
//! - **Depends on.** Statement completion.
//! - **Must not know.** How an extraction is parsed into a Model.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::suggest_statement;

const JUNCTION: &str = "CREATE JUNCTION merge FROM orders UNPARAMETRIZED TO routed SET result = ";

#[test]
fn json_extraction_body_does_not_change_route_completion_context() {
    let literal = format!("{JUNCTION}1 ");
    for expression in [
        "JSON_VALUE(input.doc, '$.count')",
        "JSON_VALUE::<I64>(input.doc, '$.count')",
        "TRY_JSON_VALUE(input.doc, '$[\"odd key\"][0]')",
        "TRY_JSON_VALUE::<VEC<VEC<I64>>>(input.doc, '$[\"odd key\"][0]')",
        "JSON_VALUE::<ARRAY<F64, 2>>(input.doc, '$.point')",
        "JSON_EXISTS(input.doc, '$.note')",
    ] {
        let input = format!("{JUNCTION}{expression} ");
        assert_eq!(
            suggest_statement(&literal, literal.len()),
            suggest_statement(&input, input.len()),
            "completion changed after {expression}",
        );
    }

    for unfinished in [
        "JSON_VALUE(input.doc, ",
        "TRY_JSON_VALUE::<I64>(input.doc, ",
        "JSON_EXISTS(input.doc, ",
    ] {
        let input = format!("{JUNCTION}{unfinished}");
        assert_eq!(
            suggest_statement(&input, input.len()),
            Vec::<String>::new(),
            "a JSON-path literal position is not an expression operand: {unfinished}"
        );
    }
    for operand in ["JSON_EXISTS(", "JSON_VALUE(", "TRY_JSON_VALUE::<STRING>("] {
        let input = format!("{JUNCTION}{operand}");
        assert!(
            suggest_statement(&input, input.len()).contains(&"ref:expression_function".to_string()),
            "a document is an expression operand: {operand}"
        );
    }
}

#[test]
fn json_value_completion_offers_the_call_and_the_declared_type() {
    for function in ["JSON_VALUE", "TRY_JSON_VALUE"] {
        let call = format!("{JUNCTION}{function} ");
        assert_eq!(suggest_statement(&call, call.len()), ["(", "::<"]);

        for open in ["::<", "::<VEC<", "::<ARRAY<VEC<"] {
            let argument = format!("{JUNCTION}{function}{open}");
            let suggestions = suggest_statement(&argument, argument.len());
            for ty in ["ARRAY", "VEC", "I64", "BOOL", "STRING", "F64"] {
                assert!(
                    suggestions.iter().any(|item| item == ty),
                    "{argument}: {suggestions:?}"
                );
            }
            assert!(
                !suggestions
                    .iter()
                    .any(|item| item.starts_with("ref:expression")),
                "{argument}: {suggestions:?}"
            );
            assert!(!suggestions.iter().any(|item| item == "WHERE"));
        }

        let argument = format!("{JUNCTION}{function}::<ARRAY<I64, ");
        assert_eq!(
            suggest_statement(&argument, argument.len()),
            ["array_length"]
        );
    }
}
