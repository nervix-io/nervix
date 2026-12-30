//! Snowflake name, client setting and answer declaration evidence.
//!
//! Layer: test harness.
//! - **Owns.** The current contracts of the Snowflake client's settings, of the one rule every
//!   Snowflake name follows, and of what each answer of the service means.
//! - **Depends on.** The Snowflake vocabulary, its shared validation boundary and the bounded
//!   generators.
//! - **Must not know.** The SQL API, HTTP, SQL text or the runtime graph.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns Snowflake vocabulary conformance")
)]

use meticulous::ResultExt as _;
use nervix_connector_snowflake_declarations::SNOWFLAKE_NAME_FORM;

use super::*;
use crate::{EmitterRetryPolicy, RetryPolicy};

/// The settings that each name one object of the account.
const NAME_SETTINGS: [&str; 4] = ["database", "role", "schema", "warehouse"];

/// Every setting the client of a table emitter needs, as its connector reads them.
fn complete_client() -> Vec<ClientConfigEntry> {
    let settings = [
        ("endpoint", "https://example-test.snowflakecomputing.com"),
        ("database", "LAB"),
        ("schema", "PUBLIC"),
        ("warehouse", "COMPUTE_WH"),
        ("role", "READINGS_WRITER"),
        ("token_file", "/mount/writer_identity/pat"),
        ("connect_timeout_ms", "5000"),
        ("status_interval_ms", "250"),
        ("timeout_ms", "30000"),
    ];
    let mut entries = Vec::new();
    for (key, value) in settings {
        entries.push(ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        });
    }
    entries
}

/// The complete client with `key` set to `value`.
fn client_with(key: &str, value: &str) -> Vec<ClientConfigEntry> {
    let mut entries = complete_client();
    entries.retain(|entry| entry.key != key);
    entries.push(ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    });
    entries
}

fn table_emitter() -> SnowflakeTableEmitter {
    SnowflakeTableEmitter {
        mode: SnowflakeTablePublishingMode::Ack {
            retry_policy: EmitterRetryPolicy {
                pacing: RetryPolicy {
                    backoff: "250ms".to_string(),
                    max_backoff: "30s".to_string(),
                },
                give_up_after: None,
                lost_in_flight: None,
            },
        },
        client: ClientName::try_from("readings_writer").assured("the fixture is a client name"),
        table: SnowflakeTableName::parse("Measurements").assured("the fixture is a table name"),
        values: Vec::new(),
    }
}

#[test]
fn a_complete_client_is_accepted_with_and_without_its_own_trust_root() {
    validate_snowflake_client_config(&complete_client())
        .assured("the client names every setting it needs");
    validate_snowflake_client_config(&client_with("tls_ca_file", "/mount/writer_identity/ca.pem"))
        .assured("a client may bring the trust root of a private endpoint");
}

#[test]
fn a_client_without_a_required_setting_is_refused_by_that_setting() {
    for key in [
        "endpoint",
        "database",
        "schema",
        "warehouse",
        "role",
        "token_file",
        "connect_timeout_ms",
        "status_interval_ms",
    ] {
        let mut entries = complete_client();
        entries.retain(|entry| entry.key != key);
        let report = validate_snowflake_client_config(&entries)
            .expect_err("no request can be sent without the setting");
        assert_eq!(
            report.current_context(),
            &ClientConfigSchemaError::MissingRequired { key }
        );
    }
}

#[test]
fn a_client_takes_only_the_settings_its_connector_declares() {
    for key in ["token", "password", "insecure", "proxy_url", "account"] {
        let report = validate_snowflake_client_config(&client_with(key, "value"))
            .expect_err("a setting nobody reads is refused");
        assert_eq!(
            report.current_context(),
            &ClientConfigSchemaError::UnknownKey {
                key: key.to_string()
            }
        );
    }
}

#[test]
fn both_waits_of_a_client_are_positive_whole_milliseconds() {
    for key in ["connect_timeout_ms", "status_interval_ms", "timeout_ms"] {
        validate_snowflake_client_config(&client_with(key, "1"))
            .assured("one millisecond is a positive duration");
        for refused in ["", "0", "-1", "1.5", "5s", "18446744073709551616"] {
            let report = validate_snowflake_client_config(&client_with(key, refused))
                .expect_err("a wait is a positive whole number of milliseconds");
            assert!(
                matches!(
                    report.current_context(),
                    ClientConfigSchemaError::InvalidValue { key: named, .. } if named == key
                ),
                "{key} = {refused:?}: {report:#}"
            );
        }
    }
}

#[test]
fn a_refused_name_setting_is_reported_with_the_form_of_a_snowflake_name() {
    let report = validate_snowflake_client_config(&client_with("role", "READINGS\"\"WRITER"))
        .expect_err("the role holds two double quotes in a row");
    assert_eq!(
        format!("{report:#}"),
        format!(
            "invalid client config key 'role': expected {SNOWFLAKE_NAME_FORM}: holds two double \
             quotes in a row, which it may not hold"
        )
    );
}

/// The outcome the emitter's declaration gives one named code.
fn outcome_of_code(code: &str) -> Option<ConnectorOutcome> {
    SNOWFLAKE_ERROR_CODES.outcome_of(ExternalResponseCode::Code(code))
}

/// The outcome the emitter's declaration gives a request refused with one HTTP status.
fn outcome_of_status(status: u32) -> Option<ConnectorOutcome> {
    SNOWFLAKE_ERROR_CODES.outcome_of(ExternalResponseCode::Number(status))
}

#[test]
fn only_an_answer_about_a_value_or_the_size_of_a_request_refuses_rows() {
    for code in [
        "100072", "100078", "22001", "22003", "22007", "22008", "22018",
    ] {
        assert_eq!(
            outcome_of_code(code),
            Some(ConnectorOutcome::RecordRejection),
            "{code}"
        );
    }
    assert_eq!(
        outcome_of_status(413),
        Some(ConnectorOutcome::RecordRejection)
    );

    let mut refusing = 0;
    for declared in SNOWFLAKE_ERROR_CODES.outcomes {
        if declared.outcome == ConnectorOutcome::RecordRejection {
            refusing += 1;
        }
    }
    assert_eq!(refusing, 8, "no other declared answer refuses a row");
}

#[test]
fn an_answer_the_operator_has_to_act_on_is_a_misconfiguration() {
    for code in [
        "000606", "002003", "002043", "090073", "090105", "090106", "390186", "390201", "42000",
        "42501", "42601", "42S02",
    ] {
        assert_eq!(
            outcome_of_code(code),
            Some(ConnectorOutcome::Misconfiguration),
            "{code}"
        );
    }
    for status in [400, 401, 403, 404, 405, 415] {
        assert_eq!(
            outcome_of_status(status),
            Some(ConnectorOutcome::Misconfiguration),
            "{status}"
        );
    }
}

#[test]
fn an_outage_or_an_answer_nobody_declared_never_refuses_a_row() {
    for code in ["57014", "57P03"] {
        assert_eq!(
            outcome_of_code(code),
            Some(ConnectorOutcome::Transient),
            "{code}"
        );
    }
    for status in [429, 500, 503, 504] {
        assert_eq!(
            outcome_of_status(status),
            Some(ConnectorOutcome::Transient),
            "{status}"
        );
    }
    // SQLSTATE 22000 is also the state of a session without a current database, so it says nothing
    // about a row.
    for code in [
        "22000", "22012", "08001", "02000", "XX000", "000603", "000604", "999999", "",
    ] {
        assert_eq!(outcome_of_code(code), None, "{code}");
    }
    for status in [408, 422, 502] {
        assert_eq!(outcome_of_status(status), None, "{status}");
    }
}

#[test]
fn bolero_every_snowflake_name_follows_one_rule_wherever_it_is_written() {
    use nervix_arbitrary::{Arbitrary, Domain, Entropy};

    /// What a name is spelled from and what the rule refuses. A quote and a backslash stand alone,
    /// so they meet in every order.
    const PIECES: [&str; 14] = [
        "a", "Z", "0", " ", ".", "'", "\"", "\\", "é", "中", "🎉", "\n", "\0", "\u{7f}",
    ];
    /// The most characters a Snowflake name holds, stated apart from the rule.
    const LONGEST: usize = 255;

    /// A short text of any pieces, or one around the longest length whose last piece is any.
    fn text(entropy: &mut Entropy<'_>) -> String {
        let mut text = String::new();
        if entropy.flag() {
            for _ in 0..entropy.boundary_biased(250..=257) {
                text.push('é');
            }
            text.push_str(entropy.pick(PIECES));
            return text;
        }
        for _ in 0..entropy.boundary_biased(0..=12) {
            text.push_str(entropy.pick(PIECES));
        }
        text
    }

    /// The rule read one character at a time.
    fn expected(text: &str) -> Result<(), ExternalNameError> {
        let mut characters = 0;
        let mut control = None;
        let mut two_quotes = false;
        let mut escaped_quote = false;
        let mut previous = None;
        for ch in text.chars() {
            characters += 1;
            if control.is_none() && ch.is_control() {
                control = Some(ch);
            }
            match (previous, ch) {
                (Some('"'), '"') => two_quotes = true,
                (Some('\\'), '"') => escaped_quote = true,
                _ => {}
            }
            previous = Some(ch);
        }
        if characters == 0 {
            return Err(ExternalNameError::Empty);
        }
        if characters > LONGEST {
            return Err(ExternalNameError::TooManyCharacters {
                max: LONGEST,
                actual: characters,
            });
        }
        if let Some(ch) = control {
            return Err(ExternalNameError::InvalidChar { ch });
        }
        if two_quotes {
            return Err(ExternalNameError::InvalidSequence {
                sequence: "two double quotes in a row",
            });
        }
        if escaped_quote {
            return Err(ExternalNameError::InvalidSequence {
                sequence: "a backslash before a double quote",
            });
        }
        Ok(())
    }

    let emitter = table_emitter();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let text = text(arbitrary.entropy());
            let expected = expected(&text);

            match SnowflakeTableName::parse(&text) {
                Ok(name) => {
                    assert_eq!(expected, Ok(()), "{text:?}");
                    assert_eq!(name.as_str(), text);
                }
                Err(report) => {
                    assert_eq!(expected.as_ref(), Err(report.current_context()), "{text:?}");
                }
            }
            assert_eq!(emitter.check_value_key(&text), expected, "{text:?}");
            for key in NAME_SETTINGS {
                match (
                    validate_snowflake_client_config(&client_with(key, &text)),
                    &expected,
                ) {
                    (Ok(()), Ok(())) => {}
                    (Err(report), Err(refusal)) => {
                        assert_eq!(
                            report.current_context(),
                            &ClientConfigSchemaError::InvalidValue {
                                key: key.to_string(),
                                expected: SNOWFLAKE_NAME_FORM,
                            },
                            "{text:?}"
                        );
                        assert_eq!(
                            report.downcast_ref::<ExternalNameError>(),
                            Some(refusal),
                            "{text:?}"
                        );
                    }
                    (outcome, expected) => {
                        panic!("{key} = {text:?} gave {outcome:?} instead of {expected:?}");
                    }
                }
            }
        });
}
