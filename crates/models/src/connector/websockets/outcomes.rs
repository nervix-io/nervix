//! What the answers of a WebSocket server mean for a client connection.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The outcomes a WEBSOCKETS CONNECTION declares: the HTTP statuses that refuse its
//!   opening upgrade, a failure of TLS with its server and the status codes its peer closes with.
//! - **Depends on.** The shared outcome declarations.
//! - **Must not know.** Drivers, sockets, how an answer is read, or how the host waits after one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use crate::{ConnectorOutcome, ExternalOutcomeDeclaration, ExternalResponseCode};

/// What the connection's outcomes call a failure of TLS with the server, which carries no code of
/// its own: a certificate the client does not trust, a client identity the server refuses, or a
/// server that speaks no TLS the client can.
pub const WEBSOCKETS_TLS_FAILURE: &str = "TLS failure";

/// What a refused upgrade, a failure of TLS and a close mean for a client connection.
///
/// A number below 1000 is the HTTP status of an answer other than `101 Switching Protocols` to the
/// opening upgrade, and one of 1000 or more the status code of the peer's Close, so one number
/// names one answer. An answer this table does not name is transient, as are an ended or broken
/// connection and an elapsed deadline, which say nothing about the setup.
pub(super) const CONNECTION_OUTCOMES: &[ExternalOutcomeDeclaration] = &[
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(401),
        outcome: ConnectorOutcome::Misconfiguration,
    },
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(403),
        outcome: ConnectorOutcome::Misconfiguration,
    },
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Code(WEBSOCKETS_TLS_FAILURE),
        outcome: ConnectorOutcome::Misconfiguration,
    },
    // Policy violation, which RFC 6455 section 7.4.1 uses where no other status says why.
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(1008),
        outcome: ConnectorOutcome::Misconfiguration,
    },
    // An internal error, a service restart and a request to try again later: the server says that
    // it, and nothing of the client's, ended the connection.
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(1011),
        outcome: ConnectorOutcome::Transient,
    },
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(1012),
        outcome: ConnectorOutcome::Transient,
    },
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(1013),
        outcome: ConnectorOutcome::Transient,
    },
];
