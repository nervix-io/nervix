//! Owner checks for the outcomes a WEBSOCKETS CONNECTION declares.
//!
//! Layer: test harness.
//! - **Owns.** The complete table and the answer spaces its numbers stand for.
//! - **Depends on.** The vocabulary's WebSocket entities and their declarations.
//! - **Must not know.** Drivers, servers, or how a connector reads an answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns connection outcome evidence")
)]

use super::{WEBSOCKETS_TLS_FAILURE, outcomes::CONNECTION_OUTCOMES};
use crate::{
    ConnectorOutcome, ExternalOutcomeDeclaration, ExternalResponseCode, IngestorEntityCapabilities,
    IngestorEntityKind, WebsocketsConnectionIngestor, WebsocketsEndpointIngestor,
    WebsocketsIngestorEntity,
};

/// A refused access, a failure of TLS and a policy close are what an operator repairs; the codes a
/// server gives for its own state are passing.
#[test]
fn the_connection_declares_the_answers_an_operator_repairs_and_the_codes_that_pass() {
    let outcome = |answer, outcome| ExternalOutcomeDeclaration { answer, outcome };
    let misconfigured = ConnectorOutcome::Misconfiguration;
    let transient = ConnectorOutcome::Transient;
    let expected = [
        outcome(ExternalResponseCode::Number(401), misconfigured),
        outcome(ExternalResponseCode::Number(403), misconfigured),
        outcome(
            ExternalResponseCode::Code(WEBSOCKETS_TLS_FAILURE),
            misconfigured,
        ),
        outcome(ExternalResponseCode::Number(1008), misconfigured),
        outcome(ExternalResponseCode::Number(1011), transient),
        outcome(ExternalResponseCode::Number(1012), transient),
        outcome(ExternalResponseCode::Number(1013), transient),
    ];
    assert_eq!(CONNECTION_OUTCOMES, &expected);
    let connection = <WebsocketsConnectionIngestor as crate::IngestorEntityModel>::KIND;
    assert_eq!(
        connection,
        IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Connection)
    );
    assert_eq!(
        IngestorEntityCapabilities::external_outcomes_of(connection),
        CONNECTION_OUTCOMES
    );
    // An endpoint serves its own peers and reads no outside system's answers.
    let endpoint = <WebsocketsEndpointIngestor as crate::IngestorEntityModel>::KIND;
    assert!(IngestorEntityCapabilities::external_outcomes_of(endpoint).is_empty());
}

/// A number names one answer: an HTTP status of an upgrade below 1000, or a close code from it on.
#[test]
fn every_declared_number_stands_in_one_answer_space() {
    for declared in CONNECTION_OUTCOMES {
        match declared.answer {
            ExternalResponseCode::Number(number) => {
                assert!(
                    (100..1000).contains(&number) || (1000..5000).contains(&number),
                    "{number} is neither an HTTP status nor a close code"
                );
                assert_eq!(
                    (100..1000).contains(&number),
                    matches!(number, 401 | 403),
                    "{number}"
                );
            }
            ExternalResponseCode::Code(name) => assert_eq!(name, WEBSOCKETS_TLS_FAILURE),
            ExternalResponseCode::Class(class) => panic!("no answer names a class: {class}"),
            ExternalResponseCode::Text(text) => panic!("no driver reports text: {text}"),
            ExternalResponseCode::CodeWithText { code, text } => {
                panic!("no driver reports a code with text: {code} {text}")
            }
        }
    }
}
