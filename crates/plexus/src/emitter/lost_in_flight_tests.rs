//! The `ON LOST IN FLIGHT` clause of an emitter's publishing mode and its `SET ON LOST IN FLIGHT`
//! alteration.
//!
//! Layer: test harness.
//! - **Owns.** Parsing, canonical rendering, completion and declared refusals of the clause.
//! - **Depends on.** The composed emitter grammar and the vocabulary's lost-in-flight declarations.
//! - **Must not know.** Which client transport requires the clause, the registry or the host.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;

use super::*;

/// A Syslog collector whose `MODE` ends with `policy` after its pacing.
fn collector(policy: &str) -> String {
    format!(
        "CREATE SYSLOG COLLECTOR EMITTER forward FROM events TO forwarder MODE NO ACK RETRY \
         POLICY BACKOFF 250ms MAX 30s {policy} ENCODE USING event_codec INHERIT ALL FLUSH \
         IMMEDIATE ON GENERAL ERROR LOG;"
    )
}

fn declared_action(source: &str) -> Option<LostInFlightAction> {
    parse_create_emitter(source)
        .assured("the fixture emitter parses")
        .connector
        .publishing()
        .retry_policy()
        .lost_in_flight
}

#[test]
fn every_action_follows_the_retry_policy_and_reads_back_canonically() {
    for (written, action) in [
        ("ON LOST IN FLIGHT RESEND", LostInFlightAction::Resend),
        (
            "ON LOST IN FLIGHT ASSUME DELIVERED",
            LostInFlightAction::AssumeDelivered,
        ),
        ("ON LOST IN FLIGHT FAIL", LostInFlightAction::Fail),
        (
            "GIVE UP AFTER 10m ON LOST IN FLIGHT FAIL",
            LostInFlightAction::Fail,
        ),
        // Keywords are case-insensitive tokens.
        (
            "on lost in flight assume delivered",
            LostInFlightAction::AssumeDelivered,
        ),
    ] {
        let source = collector(written);
        assert_eq!(declared_action(&source), Some(action), "{source}");
        let rendered = parse_create_emitter(&source)
            .assured("the fixture emitter parses")
            .to_canonical_plexus()
            .assured("the fixture emitter renders");
        assert!(
            rendered.contains(&format!("ON LOST IN FLIGHT {}", action.keywords())),
            "{rendered}"
        );
        let statement = crate::statement::parse_statement(&source).assured("the emitter parses");
        crate::conformance_support::assert_reads_back_canonically(&statement);
    }
    assert_eq!(declared_action(&collector("")), None);
}

#[test]
fn a_partial_misplaced_or_repeated_clause_is_refused() {
    for written in [
        "ON LOST IN FLIGHT",
        "ON LOST IN FLIGHT ASSUME",
        "ON LOST FLIGHT RESEND",
        "ON LOST IN FLIGHT RESEND ON LOST IN FLIGHT FAIL",
        "ON LOST IN FLIGHT RESEND GIVE UP AFTER 10m",
        "ON LOST IN FLIGHT DELIVERED",
    ] {
        let source = collector(written);
        assert!(
            parse_create_emitter(&source).is_err(),
            "the emitter unexpectedly parsed: {source}"
        );
    }
}

/// An entity whose transfers cannot break partway refuses the clause by name, never offering it.
#[test]
fn an_entity_that_declares_no_partial_transfer_refuses_the_clause_by_name() {
    let source = "CREATE KAFKA TOPIC EMITTER emit FROM p99 TO broker TOPIC 'events' MODE NO ACK \
                  RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT RESEND ENCODE USING \
                  my_codec FLUSH IMMEDIATE ON GENERAL ERROR LOG;";
    let error = parse_create_emitter(source)
        .err()
        .assured("a Kafka emitter refuses the clause");
    assert!(
        format!("{error:?}").contains("KAFKA TOPIC emitters take no ON LOST IN FLIGHT"),
        "{error:?}"
    );

    let after_pacing = "CREATE KAFKA TOPIC EMITTER emit FROM p99 TO broker TOPIC 'events' MODE NO \
                        ACK RETRY POLICY BACKOFF 250ms MAX 30s ";
    let suggestions = suggest_create_emitter(after_pacing, after_pacing.len());
    assert!(
        !suggestions.contains(&"ON LOST IN FLIGHT".to_string()),
        "{suggestions:?}"
    );

    let alter = "ALTER KAFKA TOPIC EMITTER emit SET ON LOST IN FLIGHT RESEND;";
    let error = parse_alter_emitter(alter)
        .err()
        .assured("a Kafka emitter refuses the alteration");
    assert!(
        format!("{error:?}").contains("KAFKA TOPIC emitters take no ON LOST IN FLIGHT"),
        "{error:?}"
    );
    let prefix = "ALTER KAFKA TOPIC EMITTER emit SET ";
    let suggestions = suggest_alter_emitter(prefix, prefix.len());
    assert!(
        !suggestions.contains(&"ON LOST IN FLIGHT".to_string()),
        "{suggestions:?}"
    );
}

/// Completion offers the clause as one composed item once the pacing is complete, after `GIVE UP
/// AFTER` too, and then each action as one item.
#[test]
fn completion_offers_the_clause_and_its_actions_as_whole_phrases() {
    let after_pacing = "CREATE SYSLOG COLLECTOR EMITTER forward FROM events TO forwarder MODE NO \
                        ACK RETRY POLICY BACKOFF 250ms MAX 30s ";
    let suggestions = suggest_create_emitter(after_pacing, after_pacing.len());
    for expected in ["ON LOST IN FLIGHT", "GIVE UP AFTER", "ENCODE USING"] {
        assert!(
            suggestions.contains(&expected.to_string()),
            "{expected}: {suggestions:?}"
        );
    }
    assert!(!suggestions.contains(&"ON".to_string()), "{suggestions:?}");

    let after_limit = format!("{after_pacing}GIVE UP AFTER 10m ");
    let suggestions = suggest_create_emitter(&after_limit, after_limit.len());
    assert!(
        suggestions.contains(&"ON LOST IN FLIGHT".to_string()),
        "{suggestions:?}"
    );

    let after_phrase = format!("{after_pacing}ON LOST IN FLIGHT ");
    let suggestions = suggest_create_emitter(&after_phrase, after_phrase.len());
    let mut expected = vec![
        "ASSUME DELIVERED".to_string(),
        "FAIL".to_string(),
        "RESEND".to_string(),
    ];
    let mut offered = suggestions.clone();
    offered.sort();
    expected.sort();
    assert_eq!(offered, expected);

    let after_action = format!("{after_phrase}RESEND ");
    let suggestions = suggest_create_emitter(&after_action, after_action.len());
    assert!(
        !suggestions.contains(&"ON LOST IN FLIGHT".to_string()),
        "{suggestions:?}"
    );
    assert!(
        !suggestions.contains(&"GIVE UP AFTER".to_string()),
        "{suggestions:?}"
    );
    assert!(
        suggestions.contains(&"ENCODE USING".to_string()),
        "{suggestions:?}"
    );
}

#[test]
fn set_on_lost_in_flight_names_the_action_of_the_current_mode() {
    for kind in ["SYSLOG COLLECTOR", "CLICKHOUSE TABLE"] {
        for action in LostInFlightAction::ALL {
            let source = format!(
                "ALTER {kind} EMITTER forward SET ON LOST IN FLIGHT {};",
                action.keywords()
            );
            let parsed = parse_alter_emitter(&source)
                .unwrap_or_else(|error| panic!("{source} must parse: {error:?}"));
            assert_eq!(
                parsed.operations,
                vec![AlterEmitterOperation::SetLostInFlight { action }]
            );
            let statement =
                crate::statement::parse_statement(&source).assured("the alteration parses");
            crate::conformance_support::assert_reads_back_canonically(&statement);
        }
    }
    let prefix = "ALTER SYSLOG COLLECTOR EMITTER forward SET ";
    let suggestions = suggest_alter_emitter(prefix, prefix.len());
    assert!(
        suggestions.contains(&"ON LOST IN FLIGHT".to_string()),
        "{suggestions:?}"
    );
    let prefix = "ALTER SYSLOG COLLECTOR EMITTER forward SET ON LOST IN FLIGHT ";
    let mut suggestions = suggest_alter_emitter(prefix, prefix.len());
    suggestions.sort();
    assert_eq!(
        suggestions,
        vec![
            "ASSUME DELIVERED".to_string(),
            "FAIL".to_string(),
            "RESEND".to_string()
        ]
    );
    for partial in [
        "ALTER SYSLOG COLLECTOR EMITTER forward SET ON LOST IN FLIGHT;",
        "ALTER SYSLOG COLLECTOR EMITTER forward SET ON LOST FLIGHT RESEND;",
    ] {
        assert!(parse_alter_emitter(partial).is_err(), "{partial}");
    }
}

#[test]
fn clickhouse_completes_and_renders_each_action_in_ack_mode() {
    let prefix = "CREATE CLICKHOUSE TABLE EMITTER emit FROM events TO db TABLE 'events' MODE ACK \
                  RETRY POLICY BACKOFF 250ms MAX 30s ";
    let tail = "VALUES { 'value' = input.value } BATCH MAX MESSAGES 2 MAX SIZE 1MiB FLUSH \
                IMMEDIATE ON GENERAL ERROR LOG;";
    let suggestions = suggest_create_emitter(prefix, prefix.len());
    assert!(
        suggestions.contains(&"ON LOST IN FLIGHT".to_string()),
        "{suggestions:?}"
    );
    for action in LostInFlightAction::ALL {
        let source = format!("{prefix}ON LOST IN FLIGHT {} {tail}", action.keywords());
        assert_eq!(declared_action(&source), Some(action));
        let statement = crate::statement::parse_statement(&source).assured("the emitter parses");
        crate::conformance_support::assert_reads_back_canonically(&statement);
    }
}

/// `SET MODE` writes the clause with the mode it belongs to, and an alteration that sets an error
/// arm after `SET ON` still parses as one.
#[test]
fn set_mode_carries_the_clause_and_set_on_error_arms_still_parse() {
    let source = "ALTER SYSLOG COLLECTOR EMITTER forward SET MODE NO ACK RETRY POLICY BACKOFF \
                  250ms MAX 30s ON LOST IN FLIGHT ASSUME DELIVERED;";
    let statement = crate::statement::parse_statement(source).assured("the alteration parses");
    let rendered = statement
        .to_canonical_plexus()
        .assured("the alteration renders");
    assert!(
        rendered.contains("ON LOST IN FLIGHT ASSUME DELIVERED"),
        "{rendered}"
    );
    crate::conformance_support::assert_reads_back_canonically(&statement);

    let arm = "ALTER SYSLOG COLLECTOR EMITTER forward SET ON ANY ERROR LOG;";
    assert!(
        crate::statement::parse_statement(arm).is_ok(),
        "an error arm after SET ON keeps its own grammar"
    );
}
