//! Unit tests for expected subscription payload fragment-set validation and matching.
//!
//! Layer: test harness.
//! - **Owns.** Regression tests covering subsumed single- and multi-fragment lines, identical
//!   duplicate lines, arrival-order independence and unexpected payload rejection.
//! - **Depends on.** The fragment-set validation and matching module.
//! - **Must not know.** Scenario state, active subscriptions or cluster lifecycles.

use crate::fragment_sets::{ExpectedFragmentSets, MatchResult};

fn line(fragments: &[&str]) -> Vec<String> {
    let mut result = Vec::with_capacity(fragments.len());
    for fragment in fragments {
        result.push((*fragment).to_owned());
    }
    result
}

#[test]
fn rejects_numeric_prefix_subsumption_in_forward_order() {
    let expected = vec![line(&[r#""seq":1"#]), line(&[r#""seq":101"#])];
    let Err(error) = ExpectedFragmentSets::new(expected) else {
        panic!("expected subsumed fragment sets to be rejected");
    };
    let message = error.to_string();
    assert!(
        message.contains("line 1 (\"seq\":1)"),
        "error must name broader line: {message}"
    );
    assert!(
        message.contains("line 2 (\"seq\":101)"),
        "error must name narrower line: {message}"
    );
}

#[test]
fn rejects_numeric_prefix_subsumption_in_reverse_order() {
    let expected = vec![line(&[r#""seq":101"#]), line(&[r#""seq":1"#])];
    let Err(error) = ExpectedFragmentSets::new(expected) else {
        panic!("expected subsumed fragment sets to be rejected regardless of order");
    };
    let message = error.to_string();
    assert!(
        message.contains("line 2 (\"seq\":1)"),
        "error must name broader line: {message}"
    );
    assert!(
        message.contains("line 1 (\"seq\":101)"),
        "error must name narrower line: {message}"
    );
}

#[test]
fn rejects_multi_fragment_line_subsumed_on_same_branch() {
    let expected = vec![
        line(&[
            r#"key={"tenant":"alpha"}"#,
            r#""tenant":"alpha""#,
            r#""seq":1"#,
        ]),
        line(&[
            r#"key={"tenant":"alpha"}"#,
            r#""tenant":"alpha""#,
            r#""seq":11"#,
        ]),
    ];
    let Err(error) = ExpectedFragmentSets::new(expected) else {
        panic!("expected subsumed multi-fragment sets to be rejected");
    };
    let message = error.to_string();
    assert!(
        message.contains(r#"line 1 (key={"tenant":"alpha"} | "tenant":"alpha" | "seq":1)"#),
        "error must name broader multi-fragment line: {message}"
    );
    assert!(
        message.contains(r#"line 2 (key={"tenant":"alpha"} | "tenant":"alpha" | "seq":11)"#),
        "error must name narrower multi-fragment line: {message}"
    );
}

#[test]
fn rejects_line_whose_fragments_are_a_strict_subset_of_another_line() {
    let expected = vec![
        line(&[r#""tenant":"alpha""#]),
        line(&[r#""tenant":"alpha""#, r#""seq":2}"#]),
    ];
    let Err(error) = ExpectedFragmentSets::new(expected) else {
        panic!("expected subset fragment line to be rejected");
    };
    let message = error.to_string();
    assert!(
        message.contains(r#"line 1 ("tenant":"alpha")"#),
        "error must name broader subset line: {message}"
    );
    assert!(
        message.contains(r#"line 2 ("tenant":"alpha" | "seq":2})"#),
        "error must name narrower superset line: {message}"
    );
}

#[test]
fn rejects_empty_fragment_set_beside_another_line() {
    let expected = vec![Vec::new(), line(&[r#""seq":1}"#])];
    let Err(error) = ExpectedFragmentSets::new(expected) else {
        panic!("expected empty fragment set to be rejected");
    };
    let message = error.to_string();
    assert!(
        message.contains("line 1 (<empty>)"),
        "error must name empty line: {message}"
    );
    assert!(
        message.contains(r#"line 2 ("seq":1})"#),
        "error must name other line: {message}"
    );
}

#[test]
fn allows_identical_lines_to_count_duplicate_copies() {
    let expected = vec![
        line(&[r#""tenant":"alpha""#, r#""seq":1}"#]),
        line(&[r#""tenant":"alpha""#, r#""seq":1}"#]),
        line(&[r#""tenant":"beta""#, r#""seq":2}"#]),
    ];
    let Ok(mut sets) = ExpectedFragmentSets::new(expected) else {
        panic!("identical lines must remain allowed to count duplicate deliveries");
    };
    assert_eq!(sets.len(), 3);
    assert_eq!(
        sets.take_match(r#"{"tenant":"alpha","seq":1}"#),
        MatchResult::Matched
    );
    assert_eq!(
        sets.take_match(r#"{"tenant":"beta","seq":2}"#),
        MatchResult::Matched
    );
    assert_eq!(
        sets.take_match(r#"{"tenant":"alpha","seq":1}"#),
        MatchResult::Matched
    );
    assert!(sets.is_empty());
    assert_eq!(
        sets.take_match(r#"{"tenant":"alpha","seq":1}"#),
        MatchResult::Unmatched
    );
}

#[test]
fn disambiguates_closed_rate_limit_rows_when_second_producer_arrives_first() {
    let expected = vec![
        line(&[r#""seq":1}"#]),
        line(&[r#""seq":2}"#]),
        line(&[r#""seq":3}"#]),
        line(&[r#""seq":4}"#]),
        line(&[r#""seq":5}"#]),
        line(&[r#""seq":6}"#]),
        line(&[r#""seq":101}"#]),
        line(&[r#""seq":102}"#]),
        line(&[r#""seq":103}"#]),
        line(&[r#""seq":104}"#]),
        line(&[r#""seq":105}"#]),
        line(&[r#""seq":106}"#]),
    ];
    let Ok(mut sets) = ExpectedFragmentSets::new(expected) else {
        panic!("closed numeric fragments must be accepted");
    };
    let arrivals = [
        r#"{"seq":101}"#,
        r#"{"seq":102}"#,
        r#"{"seq":103}"#,
        r#"{"seq":104}"#,
        r#"{"seq":1}"#,
        r#"{"seq":105}"#,
        r#"{"seq":2}"#,
        r#"{"seq":106}"#,
        r#"{"seq":3}"#,
        r#"{"seq":4}"#,
        r#"{"seq":5}"#,
        r#"{"seq":6}"#,
    ];
    for payload in arrivals {
        assert_eq!(
            sets.take_match(payload),
            MatchResult::Matched,
            "payload {payload} must match its own line"
        );
    }
    assert!(sets.is_empty());
    assert!(sets.remaining().is_empty());
}

#[test]
fn disambiguates_bounded_execution_rows_when_higher_seq_arrives_first() {
    let expected = vec![
        line(&[
            r#"key={"tenant":"alpha"}"#,
            r#""tenant":"alpha""#,
            r#""seq":1,"#,
        ]),
        line(&[
            r#"key={"tenant":"alpha"}"#,
            r#""tenant":"alpha""#,
            r#""seq":11,"#,
        ]),
        line(&[
            r#"key={"tenant":"alpha"}"#,
            r#""tenant":"alpha""#,
            r#""seq":13,"#,
        ]),
    ];
    let Ok(mut sets) = ExpectedFragmentSets::new(expected) else {
        panic!("comma-closed numeric fragments must be accepted");
    };
    assert_eq!(
        sets.take_match(r#"key={"tenant":"alpha"} payload={"seq":11,"tenant":"alpha"}"#),
        MatchResult::Matched
    );
    assert_eq!(
        sets.take_match(r#"key={"tenant":"alpha"} payload={"seq":13,"tenant":"alpha"}"#),
        MatchResult::Matched
    );
    assert_eq!(
        sets.take_match(r#"key={"tenant":"alpha"} payload={"seq":1,"tenant":"alpha"}"#),
        MatchResult::Matched
    );
    assert!(sets.is_empty());
}

#[test]
fn reports_unmatched_for_unexpected_payload() {
    let expected = vec![line(&[r#""seq":1}"#]), line(&[r#""seq":101}"#])];
    let Ok(mut sets) = ExpectedFragmentSets::new(expected) else {
        panic!("closed numeric fragments must be accepted");
    };
    assert_eq!(sets.take_match(r#"{"seq":999}"#), MatchResult::Unmatched);
    assert_eq!(sets.remaining().len(), 2);
}

#[test]
fn allows_different_branches_whose_numeric_fragments_share_a_prefix() {
    let expected = vec![
        line(&[r#"key={"tenant":"alpha"}"#, r#""seq":1"#]),
        line(&[r#"key={"tenant":"beta"}"#, r#""seq":11"#]),
    ];
    assert!(ExpectedFragmentSets::new(expected).is_ok());
}

#[test]
fn accepts_large_programmatic_accepted_work_window_expectation_list() {
    let mut expected = Vec::with_capacity(2052);
    for row in 3..=1028_i64 {
        let value = row * 2 - 1;
        expected.push(vec![
            r#"key={"tenant":"alpha"}"#.to_owned(),
            format!(r#""id":"a{row}""#),
            format!(r#""value":{value}"#),
        ]);
        expected.push(vec![
            r#"key={"tenant":"beta"}"#.to_owned(),
            format!(r#""id":"b{row}""#),
            format!(r#""value":{}"#, value * 10),
        ]);
    }
    let Ok(sets) = ExpectedFragmentSets::new(expected) else {
        panic!("distinct quoted row ids must pass validation");
    };
    assert_eq!(sets.len(), 2052);
}
